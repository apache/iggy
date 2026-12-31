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

#include <cstddef>
/**
 * @file iggy.hpp
 * @brief Public C++ API for the Apache Iggy client.
 */

#include <chrono>
#include <cstdint>
#include <initializer_list>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <ostream>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#if defined(__GNUC__)
#    pragma GCC diagnostic push
#    pragma GCC diagnostic ignored "-Wpedantic"
#endif
#include "absl/numeric/int128.h"
#if defined(__GNUC__)
#    pragma GCC diagnostic pop
#endif

#include "lib.rs.h"

namespace iggy {

/** @brief Advertised node addresses. A zero client port disables that transport. */
struct ClusterNodeEndpoint {
    std::string name{};
    std::string ip{};
    std::uint16_t tcp{};
    std::uint16_t quic{};
    std::uint16_t http{};
    std::uint16_t websocket{};
    std::uint16_t replica{};
    static ClusterNodeEndpoint FromFfi(ffi::ClusterNodeEndpoint value);
    [[nodiscard]] ffi::ClusterNodeEndpoint ToFfi() const;
};

/** @brief Role of the metadata replica serving a read. */
using ClusterObserverRole = ffi::ClusterObserverRole;
/** @brief Whether the observer has a recent answer from the member. */
using ClusterReachability = ffi::ClusterReachability;
/** @brief The step waiting for a participant during release activation. */
using ClusterActivationBlockerReason = ffi::ClusterActivationBlockerReason;
/** @brief Current stage of a placement operation. */
using ClusterPlacementPhase = ffi::ClusterPlacementPhase;
/** @brief An action available to the operator. */
using ClusterOperationChoice = ffi::ClusterOperationChoice;
/** @brief Progress of a group configuration change. */
using ClusterGroupMovePhase = ffi::ClusterGroupMovePhase;
/** @brief Storage condition preventing a move. */
using ClusterStoreBlockerReason = ffi::ClusterStoreBlockerReason;
/** @brief First condition holding up the operation. */
using ClusterOperationBlocker = ffi::ClusterOperationBlocker;

/** @brief Metadata view and epoch observed by the node serving the read. */
struct ClusterObservation {
    std::uint8_t observer{};
    ClusterObserverRole observer_role{};
    std::uint32_t metadata_view{};
    std::uint64_t configuration_epoch{};
    std::uint64_t served_at{};  ///< Unix time in microseconds when the observer served the reply.
    static ClusterObservation FromFfi(ffi::ClusterObservation value);
};

/** @brief The observer's latest reachability and readiness evidence for a member. */
struct MemberObservation {
    ClusterReachability reachability{};
    bool ready{};
    std::optional<std::uint64_t> answer_age{};  ///< Microseconds since the latest answer, absent without an answer.
    static MemberObservation FromFfi(ffi::MemberObservation value);
};

/** @brief Requested role in the metadata group. */
using ClusterMemberIntent = ffi::ClusterMemberIntent;
/** @brief Current role in the committed metadata configuration. */
using ClusterCommittedRole = ffi::ClusterCommittedRole;
/** @brief Distinguishes durable removal from a live stop assessment. */
using ClusterNodeStopKind = ffi::ClusterNodeStopKind;
/** @brief The requested membership, placement or release change. */
using ClusterOperationKind = ffi::ClusterOperationKind;
/** @brief Lifecycle state of a cluster operation. */
using ClusterOperationState = ffi::ClusterOperationState;

/** @brief The intended and committed roles of a node and its bound disk. */
struct ClusterMember {
    std::uint8_t node_id{};
    ClusterNodeEndpoint endpoint{};
    std::optional<std::string> rack{};
    ClusterMemberIntent intent{};
    ClusterCommittedRole committed_role{};
    std::string storage_incarnation{};
    MemberObservation observation{};
    static ClusterMember FromFfi(ffi::ClusterMember value);
};

/** @brief One page of members. Supply next as the cursor until it is absent. */
struct ClusterMemberPage {
    std::vector<ClusterMember> items{};
    std::optional<std::string> next{};
    static ClusterMemberPage FromFfi(ffi::ClusterMemberPage value);
};

/** @brief Membership revision, observer evidence and one page of nodes. */
struct ClusterMembers {
    std::string cluster_id{};
    std::uint64_t revision{};
    ClusterObservation observation{};
    std::optional<std::uint64_t> active_operation{};
    ClusterMemberPage members{};
    static ClusterMembers FromFfi(ffi::ClusterMembers value);
};

/** @brief The replica or storage group holding up release activation. */
struct ClusterActivationBlocker {
    ClusterActivationBlockerReason reason{};
    std::uint64_t namespace_id{};
    std::uint64_t incarnation{};
    std::uint64_t configuration_epoch{};
    std::uint8_t node_id{};
    std::string storage_incarnation{};
    static ClusterActivationBlocker FromFfi(ffi::ClusterActivationBlocker value);
};

/** @brief Release levels, barrier progress and remaining activation capacity. */
struct ClusterActivationStatus {
    std::uint32_t source_level{};
    std::uint32_t target_level{};
    std::uint64_t groups_total{};
    std::uint64_t groups_crossed{};
    std::uint64_t used_entries{};
    std::uint64_t reserved_entries{};
    std::uint64_t remaining_entries{};
    std::uint64_t used_bytes{};
    std::uint64_t reserved_bytes{};
    std::uint64_t remaining_bytes{};
    std::optional<ClusterActivationBlocker> blocker{};
    static ClusterActivationStatus FromFfi(ffi::ClusterActivationStatus value);
};

/** @brief A removal receipt has incarnation and decided_op. A stop assessment has safe, primaries and revision. */
struct ClusterNodeStop {
    ClusterNodeStopKind kind{};
    std::uint8_t node_id{};
    std::optional<std::string> incarnation{};
    std::optional<std::uint64_t> decided_op{};
    std::optional<bool> safe{};
    std::optional<std::uint32_t> primaries{};
    std::optional<std::uint64_t> revision{};
    static ClusterNodeStop FromFfi(ffi::ClusterNodeStop value);
};

/** @brief Placement progress, available actions and any stop assessment or removal receipt. */
struct ClusterPlacementStatus {
    ClusterPlacementPhase phase{};
    std::uint64_t operation_revision{};
    std::vector<std::uint8_t> subject_nodes{};
    std::vector<std::uint8_t> awaiting_voters{};
    std::uint64_t groups_remaining{};
    std::uint32_t moves_in_flight{};
    std::uint64_t moves_started{};
    std::uint64_t moves_completed{};
    std::uint64_t moves_abandoned{};
    std::uint64_t last_progress_op{};
    std::optional<std::uint64_t> blocked_group{};
    std::optional<std::uint8_t> blocked_node{};
    std::vector<ClusterOperationChoice> choices{};
    bool cancellable{};
    std::optional<ClusterNodeStop> stop{};
    static ClusterPlacementStatus FromFfi(ffi::ClusterPlacementStatus value);
};

/** @brief The old and new metadata voters and their transition progress. */
struct ClusterMetadataTransition {
    ClusterGroupMovePhase phase{};
    std::uint64_t target_epoch{};
    std::vector<std::uint8_t> source_voters{};
    std::vector<std::uint8_t> target_voters{};
    std::uint8_t primary_node{};
    std::vector<std::uint8_t> staged_nodes{};
    std::uint64_t cut_op{};
    std::uint64_t confirm_op{};
    static ClusterMetadataTransition FromFfi(ffi::ClusterMetadataTransition value);
};

/** @brief A storage problem. Only an unreadable segment has a start offset. */
struct ClusterStoreBlocker {
    std::uint8_t node{};
    ClusterStoreBlockerReason reason{};
    std::optional<std::uint64_t> start_offset{};
    static ClusterStoreBlocker FromFfi(ffi::ClusterStoreBlocker value);
};

/** @brief The target configuration and missing acknowledgements for a partition move. */
struct ClusterGroupMovement {
    ClusterGroupMovePhase phase{};
    std::uint64_t operation_id{};
    std::uint64_t target_epoch{};
    std::vector<std::uint8_t> target_nodes{};
    std::optional<std::uint8_t> primary_node{};
    std::uint64_t cut_op{};
    std::uint64_t confirm_op{};
    std::uint8_t witnesses_needed{};
    std::vector<std::uint8_t> witnesses_present{};
    std::vector<std::uint8_t> missing_nodes{};
    std::vector<std::uint8_t> released_nodes{};
    std::optional<ClusterStoreBlocker> store_blocker{};
    static ClusterGroupMovement FromFfi(ffi::ClusterGroupMovement value);
};

/** @brief The activation barrier for one group and whether it crossed that barrier. */
struct ClusterGroupActivation {
    std::uint64_t barrier_op{};
    bool crossed{};
    static ClusterGroupActivation FromFfi(ffi::ClusterGroupActivation value);
};

/** @brief Observed position of a group and its movement or release activation progress. */
struct ClusterGroupProgress {
    std::uint64_t namespace_id{};
    std::uint64_t created_revision{};
    std::uint32_t view{};
    std::uint64_t commit{};
    std::uint64_t age{};  ///< Microseconds since the latest progress report.
    bool stale{};
    std::optional<ClusterGroupMovement> movement{};
    std::optional<ClusterGroupActivation> activation{};
    static ClusterGroupProgress FromFfi(ffi::ClusterGroupProgress value);
};

/** @brief Group progress in namespace order. Follow next even when items is empty. */
struct ClusterGroupPage {
    std::vector<ClusterGroupProgress> items{};
    std::optional<std::string> next{};
    static ClusterGroupPage FromFfi(ffi::ClusterGroupPage value);
};

/** @brief The durable status of one cluster operation and one page of its groups. */
struct ClusterOperation {
    std::uint64_t operation_id{};
    std::string request_id{};
    ClusterOperationKind kind{};
    ClusterOperationState state{};
    std::uint64_t revision{};
    std::uint8_t node_id{};
    std::uint64_t created_at{};  ///< Unix time in microseconds when the operation began.
    std::uint64_t expires_at{};  ///< Grant expiry as Unix time in microseconds, zero for non-admissions.
    std::uint64_t updated_op{};
    std::string bound_incarnation{};
    ClusterOperationBlocker blocker{};
    ClusterObservation observation{};
    std::optional<ClusterPlacementStatus> placement{};
    std::optional<ClusterMetadataTransition> metadata{};
    std::optional<ClusterActivationStatus> activation{};
    ClusterGroupPage groups{};
    static ClusterOperation FromFfi(ffi::ClusterOperation value);
};

/** @brief A mutation receipt. An identical retry returns the original operation ID and sets existing. */
struct ClusterMutation {
    std::uint64_t operation_id{};
    std::uint64_t revision{};
    std::uint8_t node_id{};
    bool existing{};
    static ClusterMutation FromFfi(ffi::ClusterMutation value);
};

/** @brief Select the active operation or look up a specific operation ID or request ID. */
class ClusterOperationSelector {
  public:
    static ClusterOperationSelector Active() { return ClusterOperationSelector(Kind::Active, 0, {}); }
    static ClusterOperationSelector Operation(std::uint64_t id) {
        return ClusterOperationSelector(Kind::Operation, id, {});
    }
    static ClusterOperationSelector Request(std::string id) {
        return ClusterOperationSelector(Kind::Request, 0, std::move(id));
    }
    [[nodiscard]] ffi::ClusterOperationSelector ToFfi() const;

  private:
    using Kind = ffi::ClusterSelectorKind;
    ClusterOperationSelector(Kind kind, std::uint64_t operation_id, std::string request_id)
        : kind_(kind), operation_id_(operation_id), request_id_(std::move(request_id)) {}
    Kind kind_;
    std::uint64_t operation_id_;
    std::string request_id_;
};

/** @brief Admit a learner with a cluster-bound grant verifier. An absent requested_slot selects a free slot. */
struct AdmitClusterNode {
    std::string request_id{};
    std::uint64_t expected_revision{};
    std::optional<std::uint8_t> requested_slot{};
    ClusterNodeEndpoint endpoint{};
    std::optional<std::string> rack{};
    std::string grant_verifier{};
    std::uint64_t expires_at{};  ///< Grant expiry as Unix time in microseconds.
    [[nodiscard]] ffi::AdmitClusterNode ToFfi() const;
};

/** @brief Cancel a pending operation or close a maintenance window by operation ID. */
struct CancelClusterOperation {
    std::string request_id{};
    std::uint64_t expected_revision{};
    std::uint64_t operation_id{};
    CancelClusterOperation(std::string request_id, std::uint64_t expected_revision, std::uint64_t operation_id)
        : request_id(std::move(request_id)), expected_revision(expected_revision), operation_id(operation_id) {}
    [[nodiscard]] ffi::CancelClusterOperation ToFfi() const;
};

/** @brief Move a partition to target_nodes and designate its first primary. */
struct MoveClusterPartition {
    std::string request_id{};
    std::uint64_t expected_revision{};
    std::uint32_t stream_id{};
    std::uint32_t topic_id{};
    std::uint32_t partition_id{};
    std::vector<std::uint8_t> target_nodes{};
    std::uint8_t primary_node{};

    MoveClusterPartition(std::string request_id,
                         std::uint64_t expected_revision,
                         std::uint32_t stream_id,
                         std::uint32_t topic_id,
                         std::uint32_t partition_id,
                         std::vector<std::uint8_t> target_nodes,
                         std::uint8_t primary_node)
        : request_id(std::move(request_id)),
          expected_revision(expected_revision),
          stream_id(stream_id),
          topic_id(topic_id),
          partition_id(partition_id),
          target_nodes(std::move(target_nodes)),
          primary_node(primary_node) {}
    [[nodiscard]] ffi::MoveClusterPartition ToFfi() const;
};

/** @brief Move a node's copies away before releasing its disk. */
struct EvacuateClusterNode {
    std::string request_id{};
    std::uint64_t expected_revision{};
    std::uint8_t node_id{};

    EvacuateClusterNode(std::string request_id, std::uint64_t expected_revision, std::uint8_t node_id)
        : request_id(std::move(request_id)), expected_revision(expected_revision), node_id(node_id) {}
    [[nodiscard]] ffi::EvacuateClusterNode ToFfi() const;
};

/** @brief Spread copies over the specified nodes in ascending node ID order. */
struct RedistributeClusterNodes {
    std::string request_id{};
    std::uint64_t expected_revision{};
    std::vector<std::uint8_t> node_ids{};

    RedistributeClusterNodes(std::string request_id,
                             std::uint64_t expected_revision,
                             std::vector<std::uint8_t> node_ids)
        : request_id(std::move(request_id)), expected_revision(expected_revision), node_ids(std::move(node_ids)) {}
    [[nodiscard]] ffi::RedistributeClusterNodes ToFfi() const;
};

/** @brief Move the departing node's copies to the designated empty spare. */
struct ReplaceClusterNode {
    std::string request_id{};
    std::uint64_t expected_revision{};
    std::uint8_t node_id{};
    std::uint8_t spare_node_id{};

    ReplaceClusterNode(std::string request_id,
                       std::uint64_t expected_revision,
                       std::uint8_t node_id,
                       std::uint8_t spare_node_id)
        : request_id(std::move(request_id)),
          expected_revision(expected_revision),
          node_id(node_id),
          spare_node_id(spare_node_id) {}
    [[nodiscard]] ffi::ReplaceClusterNode ToFfi() const;
};

/** @brief Open a maintenance window. Check the operation's stop assessment before stopping the node. */
struct MaintainClusterNode {
    std::string request_id{};
    std::uint64_t expected_revision{};
    std::uint8_t node_id{};

    MaintainClusterNode(std::string request_id, std::uint64_t expected_revision, std::uint8_t node_id)
        : request_id(std::move(request_id)), expected_revision(expected_revision), node_id(node_id) {}
    [[nodiscard]] ffi::MaintainClusterNode ToFfi() const;
};

/** @brief Promote bound learners to metadata voters and name the first primary. */
struct PromoteMetadataVoters {
    std::string request_id{};
    std::uint64_t expected_revision{};
    std::vector<std::uint8_t> nodes{};
    std::uint8_t primary_node{};

    PromoteMetadataVoters(std::string request_id,
                          std::uint64_t expected_revision,
                          std::vector<std::uint8_t> nodes,
                          std::uint8_t primary_node)
        : request_id(std::move(request_id)),
          expected_revision(expected_revision),
          nodes(std::move(nodes)),
          primary_node(primary_node) {}
    [[nodiscard]] ffi::PromoteMetadataVoters ToFfi() const;
};

/** @brief Remove a metadata voter and designate a remaining voter as primary. */
struct RemoveMetadataVoter {
    std::string request_id{};
    std::uint64_t expected_revision{};
    std::uint8_t node{};
    std::uint8_t primary_node{};

    RemoveMetadataVoter(std::string request_id,
                        std::uint64_t expected_revision,
                        std::uint8_t node,
                        std::uint8_t primary_node)
        : request_id(std::move(request_id)),
          expected_revision(expected_revision),
          node(node),
          primary_node(primary_node) {}
    [[nodiscard]] ffi::RemoveMetadataVoter ToFfi() const;
};

/** @brief Activate the target release level from the expected source level. */
struct ActivateRelease {
    std::string request_id{};
    std::uint64_t expected_revision{};
    std::uint32_t source_level{};
    std::uint32_t target_level{};
    ActivateRelease(std::string request_id,
                    std::uint64_t expected_revision,
                    std::uint32_t source_level,
                    std::uint32_t target_level)
        : request_id(std::move(request_id)),
          expected_revision(expected_revision),
          source_level(source_level),
          target_level(target_level) {}
    [[nodiscard]] ffi::ActivateRelease ToFfi() const;
};

/** @brief The cluster name, optional geo origin and unique identifier. */
struct ClusterIdentity {
    std::string name;
    std::optional<std::string> geo_origin;
    std::optional<absl::uint128> cluster_uid;
    static ClusterIdentity FromFfi(ffi::ClusterIdentity value);
};

/** @brief An advertised replica and its transport ports, role and status. */
struct ClusterNode {
    std::uint8_t replica_id{};
    std::string name;
    std::string ip;
    std::uint16_t tcp{}, quic{}, http{}, websocket{};
    std::string role;
    std::string status;
};

/** @brief The answering server's view of the cluster roster. */
struct ClusterMetadata {
    std::string name;
    std::vector<ClusterNode> nodes;
    static ClusterMetadata FromFfi(ffi::ClusterMetadata value);
};

/** @brief Generates a nonzero request ID of 32 hexadecimal digits.
 * @throws IggyException if the random source fails.
 */
std::string GenerateClusterRequestId();

/** @brief A move-only join secret. Stream output redacts its value. */
class JoinGrantSecret {
  public:
    JoinGrantSecret(const JoinGrantSecret &)                = delete;
    JoinGrantSecret &operator=(const JoinGrantSecret &)     = delete;
    JoinGrantSecret(JoinGrantSecret &&) noexcept            = default;
    JoinGrantSecret &operator=(JoinGrantSecret &&) noexcept = default;

    /** @brief Returns 64 lowercase hex digits for the joining node.
     * @throws IggyException if the secret was moved from.
     */
    [[nodiscard]] std::string ExposeHex() const;
    friend std::ostream &operator<<(std::ostream &out, const JoinGrantSecret &) {
        return out << "JoinGrantSecret(<redacted>)";
    }

  private:
    friend JoinGrantSecret GenerateJoinGrantSecret();
    friend std::string DeriveJoinGrantVerifier(std::string_view, const JoinGrantSecret &);
    explicit JoinGrantSecret(rust::Box<ffi::JoinGrantSecret> inner) : inner_(std::move(inner)) {}
    [[nodiscard]] const ffi::JoinGrantSecret &Handle() const;
    rust::Box<ffi::JoinGrantSecret> inner_;
};

/** @brief Generates a one-time join secret.
 * @throws IggyException if the random source fails.
 */
JoinGrantSecret GenerateJoinGrantSecret();
/** @brief Derives a verifier for the 32-digit hexadecimal cluster ID.
 * @throws IggyException if the ID is malformed or the secret was moved from.
 */
std::string DeriveJoinGrantVerifier(std::string_view cluster_id, const JoinGrantSecret &secret);
/** @brief Derives a verifier from the hexadecimal cluster ID and 64-digit hexadecimal secret.
 * @throws IggyException if either argument is malformed.
 */
std::string DeriveJoinGrantVerifier(std::string_view cluster_id, std::string_view secret);

class Consumer;
class ConsumerOffsetInfo;
class ClientInfo;
class ClientInfoDetails;
class CacheMetricEntry;
class Stats;
class ConsumerGroupInfo;
class IggyBlockingClient;
class LoginInfo;
class Partition;
class Topic;
class TopicDetails;
class Stream;
class StreamDetails;
class GlobalPermissions;
class Permissions;
class StreamPermissions;
class TopicPermissions;
class PersonalAccessTokenInfo;
class UserInfo;
class UserInfoDetails;
class ConsumerGroup;
class ConsumerGroupDetails;
class ConsumerGroupMember;
class IggyMessagePolled;
class IggyMessageToSend;
class MetadataChangeCursor;
class MetadataChangeRecord;
class MetadataChanges;
class MetadataChangesQuery;
class MetadataCurrentItem;
class MetadataCurrentPageToken;
class StreamsPage;
class TopicsPage;
class PartitionsPage;
class ConsumerGroupsPage;
class UsersPage;
class OptionSpec;
class Partitioning;
class PolledMessages;
class SendMessagesConfirmation;
class SendMessagesResponse;

namespace detail {
/** @brief Internal base for string-backed option types. */
template <typename Tag>
class StringTag {
  protected:
    explicit StringTag(std::string value) : value_(std::move(value)) {}
    ~StringTag()                            = default;
    StringTag(const StringTag &)            = default;
    StringTag(StringTag &&)                 = default;
    StringTag &operator=(const StringTag &) = default;
    StringTag &operator=(StringTag &&)      = default;

    [[nodiscard]] std::string_view Value() const { return value_; }

  private:
    std::string value_;
};

/** @brief Runs a bridge call and rethrows its failure as IggyException with the call's ErrorInfo. */
template <typename Operation>
decltype(auto) RethrowAsIggyException(Operation &&operation);

/** @brief The durations of a geo topic, each empty when the topic leaves it to the server setting. */
struct GeoTopicDurations {
    std::optional<std::chrono::microseconds> fresh_upload_interval;
    std::optional<std::chrono::microseconds> consumer_offset_upload_interval;
    std::optional<std::chrono::microseconds> positions_publish_interval;
    std::optional<std::chrono::microseconds> tombstone_grace;
    std::optional<std::chrono::microseconds> positions_resume_timeout;
    std::optional<std::chrono::microseconds> long_term_rewrite_max_interval;
};

/** @brief The read cache settings of a topic in bytes, each empty when the topic leaves it to the server setting. */
struct TopicReadCache {
    std::optional<std::uint64_t> read_cache_size;
    std::optional<std::uint64_t> read_ahead;
};

/** @brief Returns a geo topic duration, which can be zero but never negative. */
inline std::chrono::microseconds GeoTopicDuration(std::chrono::microseconds duration) {
    if (duration.count() < 0) {
        throw std::invalid_argument("A geo topic duration cannot be negative");
    }
    return duration;
}

}  // namespace detail

/**
 * @brief Exception thrown when an Iggy client operation fails.
 *
 * Code() and Kind() are available only when a call forwards a typed Rust SDK
 * error, as IggyBlockingClient documents. C++ or bridge-local argument errors
 * leave Code() empty and Kind() empty, except for metadata changes, page
 * queries and cluster requests, which report the SDK error code and kind.
 * OperationId() is present only for operation_uncertain, lane_blocked,
 * operation_not_retained, partition_lane_blocked and fetch_progress_uncertain
 * errors and preserves the full unsigned 64-bit ID. BlockedPartitionId() is
 * present only for partition_lane_blocked.
 */
class IggyException : public std::runtime_error {
  public:
    explicit IggyException(const char *message) : std::runtime_error(message) {}
    explicit IggyException(const std::string &message) : std::runtime_error(message) {}

    [[nodiscard]] std::optional<std::uint32_t> Code() const noexcept { return code_; }
    [[nodiscard]] const std::string &Kind() const noexcept {
        static const std::string kNoKind;
        return kind_ ? *kind_ : kNoKind;
    }
    [[nodiscard]] std::optional<std::uint64_t> OperationId() const noexcept { return operation_id_; }
    [[nodiscard]] std::optional<std::uint32_t> BlockedPartitionId() const noexcept { return blocked_partition_id_; }

  private:
    IggyException(const std::string &message, const ffi::ErrorInfo &error) : std::runtime_error(message) {
        if (!error.kind.empty()) {
            kind_ = std::make_shared<const std::string>(error.kind);
            code_ = error.code;
        }
        if (error.has_operation_id) {
            operation_id_ = error.operation_id;
        }
        if (error.has_blocked_partition_id) {
            blocked_partition_id_ = error.blocked_partition_id;
        }
    }

    template <typename Operation>
    friend decltype(auto) detail::RethrowAsIggyException(Operation &&operation);
    friend class ReadException;

    std::optional<std::uint32_t> code_;
    // Shared, so that copying the exception cannot throw.
    std::shared_ptr<const std::string> kind_;
    std::optional<std::uint64_t> operation_id_;
    std::optional<std::uint32_t> blocked_partition_id_;
};

namespace detail {

template <typename Operation>
decltype(auto) RethrowAsIggyException(Operation &&operation) {
    ffi::ErrorInfo error_info{};
    try {
        if constexpr (std::is_invocable_v<Operation, ffi::ErrorInfo &>) {
            return std::forward<Operation>(operation)(error_info);
        } else {
            return std::forward<Operation>(operation)();
        }
    } catch (const IggyException &) {
        throw;
    } catch (const std::exception &error) {
        throw IggyException(error.what(), error_info);
    }
}

}  // namespace detail

/**
 * @brief Details returned after a successful login.
 *
 * Contains the authenticated user's ID. For HTTP connections, it also includes
 * the access token retained by the client for subsequent requests. Stateful
 * transports do not provide an access token. Treat the token as a credential:
 * do not write it to logs or expose it to untrusted code.
 */
class LoginInfo final {
  public:
    /**
     * @brief Returns the numeric ID of the authenticated user.
     * @return Numeric user ID.
     */
    [[nodiscard]] std::uint32_t UserId() const noexcept { return user_id_; }

    /**
     * @brief Returns the HTTP access token when the login returned one.
     * @return Reference to the owning optional token. Empty when the selected
     *         transport does not use an access token.
     */
    [[nodiscard]] const std::optional<std::string> &AccessToken() const noexcept { return access_token_; }

    /**
     * @brief Returns the access-token expiry when a token was returned.
     * @return Empty when no access token was returned; otherwise the
     *         server-provided expiry value.
     */
    [[nodiscard]] std::optional<std::uint64_t> AccessTokenExpiry() const noexcept { return access_token_expiry_; }

  private:
    LoginInfo(std::uint32_t user_id,
              std::optional<std::string> access_token,
              std::optional<std::uint64_t> access_token_expiry)
        : user_id_(user_id), access_token_(std::move(access_token)), access_token_expiry_(access_token_expiry) {}

    static LoginInfo FromFfi(ffi::LoginInfo login_info);

    friend class IggyBlockingClient;

    std::uint32_t user_id_;
    std::optional<std::string> access_token_;
    std::optional<std::uint64_t> access_token_expiry_;
};

/**
 * @brief The transport of a client and the address of the metadata primary that it knows.
 *
 * IggyBlockingClient::GetConnectionInfo() returns this value.
 */
class ConnectionInfo final {
  public:
    /** @brief Returns the transport: tcp, quic, http, or ws. */
    [[nodiscard]] const std::string &Protocol() const noexcept { return protocol_; }

    /** @brief Returns the endpoint of the metadata primary that the client knows, also before its link to that node
     * opens, or the URL of the API over HTTP. IggyBlockingClient::GetConnectionInfo() says what it is before the
     * client knows the primary. */
    [[nodiscard]] const std::string &ServerAddress() const noexcept { return server_address_; }

  private:
    ConnectionInfo(std::string protocol, std::string server_address)
        : protocol_(std::move(protocol)), server_address_(std::move(server_address)) {}

    static ConnectionInfo FromFfi(ffi::ConnectionInfo info);

    friend class IggyBlockingClient;

    std::string protocol_;
    std::string server_address_;
};

/**
 * @brief Identifier for a server resource.
 *
 * Create an identifier from a server-assigned numeric ID or a resource name.
 * Resource names must contain between 1 and 255 bytes. A numeric ID of zero is
 * valid.
 */
class Identifier final {
  public:
    static constexpr std::size_t kMaxIdentifierLength = 255;

    /** @brief Selects the representation stored by an Identifier. */
    enum class Kind : std::uint8_t { Numeric, String };

    /**
     * @brief Creates a numeric identifier.
     * @param id Numeric server ID.
     * @return Identifier that addresses @p id.
     */
    static Identifier Numeric(std::uint32_t id) { return Identifier(Kind::Numeric, id); }

    /**
     * @brief Creates a name-based identifier.
     * @param name Resource name.
     * @return Identifier that addresses @p name.
     * @throws IggyException if @p name is empty or exceeds 255 bytes.
     */
    static Identifier String(std::string name) {
        if (name.empty() || name.size() > kMaxIdentifierLength) {
            throw IggyException("Identifier name must contain 1 to 255 bytes");
        }
        return Identifier(Kind::String, std::move(name));
    }

    /**
     * @brief Returns this identifier's representation.
     * @return Kind::Numeric or Kind::String.
     */
    [[nodiscard]] Kind Type() const noexcept { return kind_; }

    /**
     * @brief Returns the identifier payload.
     * @return Reference to the owning payload containing the numeric ID for
     *         Kind::Numeric or the name for Kind::String. The reference
     *         remains valid while this Identifier remains alive.
     */
    [[nodiscard]] const std::variant<std::uint32_t, std::string> &Value() const noexcept { return value_; }

  private:
    Identifier(Kind kind, std::variant<std::uint32_t, std::string> value) : kind_(kind), value_(std::move(value)) {}

    [[nodiscard]] ffi::Identifier ToFfi() const;

    friend class Consumer;
    friend class IggyBlockingClient;

    Kind kind_;
    std::variant<std::uint32_t, std::string> value_;
};

/**
 * @brief Controls whether a user may authenticate.
 */
enum class UserStatus : std::uint8_t {
    Active   = 1,  ///< The user may authenticate.
    Inactive = 2,  ///< Authentication for the user is rejected.
};

/**
 * @brief Cluster-wide permissions assigned to a user.
 *
 * Global grants apply without naming individual streams or topics. Management
 * grants include the corresponding read grants. Stream and topic grants form a
 * hierarchy: managing streams includes managing topics, reading streams
 * includes reading topics, and reading topics includes polling messages and
 * managing consumer groups. Managing streams or topics also authorizes sending
 * messages; SendMessages() can grant sending without management permission.
 *
 * A default-constructed value has every flag disabled. The setters record the
 * supplied flags without expanding implied grants; the server applies the
 * hierarchy when authorizing a request.
 */
class GlobalPermissions final {
  public:
    /**
     * @brief Returns the configured cluster-management flag.
     * @return Configured flag value.
     */
    [[nodiscard]] bool ManageServers() const noexcept { return manage_servers_; }

    /**
     * @brief Returns the configured server-information read flag.
     * @return Configured flag value.
     */
    [[nodiscard]] bool ReadServers() const noexcept { return read_servers_; }

    /**
     * @brief Returns the configured user-management flag.
     * @return Configured flag value.
     */
    [[nodiscard]] bool ManageUsers() const noexcept { return manage_users_; }

    /**
     * @brief Returns the configured user-information read flag.
     * @return Configured flag value.
     */
    [[nodiscard]] bool ReadUsers() const noexcept { return read_users_; }

    /**
     * @brief Returns the configured all-stream management flag.
     * @return Configured flag value.
     */
    [[nodiscard]] bool ManageStreams() const noexcept { return manage_streams_; }

    /**
     * @brief Returns the configured all-stream read flag.
     * @return Configured flag value.
     */
    [[nodiscard]] bool ReadStreams() const noexcept { return read_streams_; }

    /**
     * @brief Returns the configured all-topic management flag.
     * @return Configured flag value.
     */
    [[nodiscard]] bool ManageTopics() const noexcept { return manage_topics_; }

    /**
     * @brief Returns the configured all-topic read flag.
     * @return Configured flag value.
     */
    [[nodiscard]] bool ReadTopics() const noexcept { return read_topics_; }

    /**
     * @brief Returns the configured all-topic message-polling flag.
     * @return Configured flag value.
     */
    [[nodiscard]] bool PollMessages() const noexcept { return poll_messages_; }

    /**
     * @brief Returns the configured all-topic message-sending flag.
     * @return Configured flag value.
     */
    [[nodiscard]] bool SendMessages() const noexcept { return send_messages_; }

    /**
     * @brief Enables or disables cluster-management permission.
     * @param enabled Requested flag value.
     * @return Reference to this permissions object.
     */
    GlobalPermissions &SetManageServers(bool enabled) {
        manage_servers_ = enabled;
        return *this;
    }

    /**
     * @brief Enables or disables permission to read server information.
     * @param enabled Requested flag value.
     * @return Reference to this permissions object.
     */
    GlobalPermissions &SetReadServers(bool enabled) {
        read_servers_ = enabled;
        return *this;
    }

    /**
     * @brief Enables or disables user-management permission.
     * @param enabled Requested flag value.
     * @return Reference to this permissions object.
     */
    GlobalPermissions &SetManageUsers(bool enabled) {
        manage_users_ = enabled;
        return *this;
    }

    /**
     * @brief Enables or disables permission to read user information.
     * @param enabled Requested flag value.
     * @return Reference to this permissions object.
     */
    GlobalPermissions &SetReadUsers(bool enabled) {
        read_users_ = enabled;
        return *this;
    }

    /**
     * @brief Enables or disables management permission for every stream.
     * @param enabled Requested flag value.
     * @return Reference to this permissions object.
     */
    GlobalPermissions &SetManageStreams(bool enabled) {
        manage_streams_ = enabled;
        return *this;
    }

    /**
     * @brief Enables or disables read permission for every stream.
     * @param enabled Requested flag value.
     * @return Reference to this permissions object.
     */
    GlobalPermissions &SetReadStreams(bool enabled) {
        read_streams_ = enabled;
        return *this;
    }

    /**
     * @brief Enables or disables management permission for every topic.
     * @param enabled Requested flag value.
     * @return Reference to this permissions object.
     */
    GlobalPermissions &SetManageTopics(bool enabled) {
        manage_topics_ = enabled;
        return *this;
    }

    /**
     * @brief Enables or disables read permission for every topic.
     * @param enabled Requested flag value.
     * @return Reference to this permissions object.
     */
    GlobalPermissions &SetReadTopics(bool enabled) {
        read_topics_ = enabled;
        return *this;
    }

    /**
     * @brief Enables or disables polling permission for every topic.
     * @param enabled Requested flag value.
     * @return Reference to this permissions object.
     */
    GlobalPermissions &SetPollMessages(bool enabled) {
        poll_messages_ = enabled;
        return *this;
    }

    /**
     * @brief Enables or disables sending permission for every topic.
     * @param enabled Requested flag value.
     * @return Reference to this permissions object.
     */
    GlobalPermissions &SetSendMessages(bool enabled) {
        send_messages_ = enabled;
        return *this;
    }

  private:
    [[nodiscard]] ffi::GlobalPermissions ToFfi() const;
    static GlobalPermissions FromFfi(ffi::GlobalPermissions permissions);

    friend class Permissions;

    bool manage_servers_{};
    bool read_servers_{};
    bool manage_users_{};
    bool read_users_{};
    bool manage_streams_{};
    bool read_streams_{};
    bool manage_topics_{};
    bool read_topics_{};
    bool poll_messages_{};
    bool send_messages_{};
};

/**
 * @brief Permissions extending a user's access to one topic.
 *
 * These flags grant access in addition to enclosing stream and global grants;
 * a disabled flag does not revoke access granted at a broader scope. Managing
 * a topic includes reading it. Reading a topic includes polling messages and
 * managing its consumer groups. Managing a topic also authorizes sending;
 * SetSendMessages() can grant sending without management permission.
 *
 * A default-constructed value has every flag disabled.
 */
class TopicPermissions final {
  public:
    /**
     * @brief Returns the configured topic-management flag.
     * @return Configured flag value.
     */
    [[nodiscard]] bool ManageTopic() const noexcept { return manage_topic_; }

    /**
     * @brief Returns the configured topic-read flag.
     * @return Configured flag value.
     */
    [[nodiscard]] bool ReadTopic() const noexcept { return read_topic_; }

    /**
     * @brief Returns the configured message-polling flag.
     * @return Configured flag value.
     */
    [[nodiscard]] bool PollMessages() const noexcept { return poll_messages_; }

    /**
     * @brief Returns the configured message-sending flag.
     * @return Configured flag value.
     */
    [[nodiscard]] bool SendMessages() const noexcept { return send_messages_; }

    /**
     * @brief Enables or disables topic-management permission.
     * @param enabled Requested flag value.
     * @return Reference to this permissions object.
     */
    TopicPermissions &SetManageTopic(bool enabled) {
        manage_topic_ = enabled;
        return *this;
    }

    /**
     * @brief Enables or disables topic-read permission.
     * @param enabled Requested flag value.
     * @return Reference to this permissions object.
     */
    TopicPermissions &SetReadTopic(bool enabled) {
        read_topic_ = enabled;
        return *this;
    }

    /**
     * @brief Enables or disables message-polling permission.
     * @param enabled Requested flag value.
     * @return Reference to this permissions object.
     */
    TopicPermissions &SetPollMessages(bool enabled) {
        poll_messages_ = enabled;
        return *this;
    }

    /**
     * @brief Enables or disables message-sending permission.
     * @param enabled Requested flag value.
     * @return Reference to this permissions object.
     */
    TopicPermissions &SetSendMessages(bool enabled) {
        send_messages_ = enabled;
        return *this;
    }

  private:
    [[nodiscard]] ffi::TopicPermissions ToFfi() const;
    static TopicPermissions FromFfi(ffi::TopicPermissions permissions);

    friend class StreamPermissions;

    bool manage_topic_{};
    bool read_topic_{};
    bool poll_messages_{};
    bool send_messages_{};
};

/**
 * @brief Permissions extending a user's access to one stream.
 *
 * Stream grants apply to the stream identified by the containing Permissions
 * map. Topic-specific grants are keyed by numeric topic ID. These flags extend
 * broader grants and cannot revoke permissions granted globally. Managing a
 * stream includes reading it and managing its topics; reading a stream includes
 * reading its topics. Managing a stream or its topics also authorizes sending;
 * SetSendMessages() can grant sending without management permission.
 *
 * A default-constructed value has every flag disabled and no topic entries.
 */
class StreamPermissions final {
  public:
    /**
     * @brief Returns the configured stream-management flag.
     * @return Configured flag value.
     */
    [[nodiscard]] bool ManageStream() const noexcept { return manage_stream_; }

    /**
     * @brief Returns the configured stream-read flag.
     * @return Configured flag value.
     */
    [[nodiscard]] bool ReadStream() const noexcept { return read_stream_; }

    /**
     * @brief Returns the configured management flag for all stream topics.
     * @return Configured flag value.
     */
    [[nodiscard]] bool ManageTopics() const noexcept { return manage_topics_; }

    /**
     * @brief Returns the configured read flag for all stream topics.
     * @return Configured flag value.
     */
    [[nodiscard]] bool ReadTopics() const noexcept { return read_topics_; }

    /**
     * @brief Returns the configured polling flag for all stream topics.
     * @return Configured flag value.
     */
    [[nodiscard]] bool PollMessages() const noexcept { return poll_messages_; }

    /**
     * @brief Returns the configured sending flag for all stream topics.
     * @return Configured flag value.
     */
    [[nodiscard]] bool SendMessages() const noexcept { return send_messages_; }

    /**
     * @brief Returns topic-specific grants keyed by numeric topic ID.
     * @return Map owned by this value.
     */
    [[nodiscard]] const std::map<std::uint32_t, TopicPermissions> &Topics() const noexcept { return topics_; }

    /**
     * @brief Enables or disables stream-management permission.
     * @param enabled Requested flag value.
     * @return Reference to this permissions object.
     */
    StreamPermissions &SetManageStream(bool enabled) {
        manage_stream_ = enabled;
        return *this;
    }

    /**
     * @brief Enables or disables stream-read permission.
     * @param enabled Requested flag value.
     * @return Reference to this permissions object.
     */
    StreamPermissions &SetReadStream(bool enabled) {
        read_stream_ = enabled;
        return *this;
    }

    /**
     * @brief Enables or disables management permission for all stream topics.
     * @param enabled Requested flag value.
     * @return Reference to this permissions object.
     */
    StreamPermissions &SetManageTopics(bool enabled) {
        manage_topics_ = enabled;
        return *this;
    }

    /**
     * @brief Enables or disables read permission for all stream topics.
     * @param enabled Requested flag value.
     * @return Reference to this permissions object.
     */
    StreamPermissions &SetReadTopics(bool enabled) {
        read_topics_ = enabled;
        return *this;
    }

    /**
     * @brief Enables or disables polling permission for all stream topics.
     * @param enabled Requested flag value.
     * @return Reference to this permissions object.
     */
    StreamPermissions &SetPollMessages(bool enabled) {
        poll_messages_ = enabled;
        return *this;
    }

    /**
     * @brief Enables or disables sending permission for all stream topics.
     * @param enabled Requested flag value.
     * @return Reference to this permissions object.
     */
    StreamPermissions &SetSendMessages(bool enabled) {
        send_messages_ = enabled;
        return *this;
    }

    /**
     * @brief Replaces the topic-specific permission map.
     * @param topics Grants keyed by numeric topic ID.
     * @return Reference to this permissions object.
     */
    StreamPermissions &SetTopics(std::map<std::uint32_t, TopicPermissions> topics) {
        topics_ = std::move(topics);
        return *this;
    }

  private:
    [[nodiscard]] ffi::StreamPermissions ToFfi() const;
    static StreamPermissions FromFfi(const ffi::StreamPermissions &permissions);

    friend class Permissions;

    bool manage_stream_{};
    bool read_stream_{};
    bool manage_topics_{};
    bool read_topics_{};
    bool poll_messages_{};
    bool send_messages_{};
    std::map<std::uint32_t, TopicPermissions> topics_;
};

/**
 * @brief Complete permission assignment for a user.
 *
 * Global permissions apply cluster-wide. Stream entries are keyed by numeric
 * stream ID and add narrower grants, including optional topic-specific grants.
 * Narrower scopes extend broader scopes and do not deny an inherited grant.
 *
 * A default-constructed value contains no grants. Passing such a value to
 * CreateUser() assigns an explicit but empty permission set; passing
 * `std::nullopt` assigns no permission object.
 */
class Permissions final {
  public:
    /**
     * @brief Returns the cluster-wide grants.
     * @return Global permissions owned by this value.
     */
    [[nodiscard]] const GlobalPermissions &Global() const noexcept { return global_; }

    /**
     * @brief Returns stream-specific grants keyed by numeric stream ID.
     * @return Map owned by this value.
     */
    [[nodiscard]] const std::map<std::uint32_t, StreamPermissions> &Streams() const noexcept { return streams_; }

    /**
     * @brief Replaces the cluster-wide grants.
     * @param global New global permissions.
     * @return Reference to this permissions object.
     */
    Permissions &SetGlobal(GlobalPermissions global) {
        global_ = global;
        return *this;
    }

    /**
     * @brief Replaces the stream-specific grants.
     * @param streams Grants keyed by numeric stream ID.
     * @return Reference to this permissions object.
     */
    Permissions &SetStreams(std::map<std::uint32_t, StreamPermissions> streams) {
        streams_ = std::move(streams);
        return *this;
    }

  private:
    [[nodiscard]] ffi::Permissions ToFfi() const;
    static Permissions FromFfi(const ffi::Permissions &permissions);

    friend class IggyBlockingClient;
    friend class UserInfoDetails;
    friend class MetadataUserChange;
    friend class MetadataUserPermissionsUpdated;

    GlobalPermissions global_;
    std::map<std::uint32_t, StreamPermissions> streams_;
};

/**
 * @brief Identifies the owner of a stored consumer offset.
 *
 * A consumer offset belongs either to an individual consumer or to a consumer
 * group. Create a value with Single() or Group(), then pass it to the consumer
 * offset operations on IggyBlockingClient.
 *
 * Individual consumers using the same identifier share a stored offset within
 * each partition. With PollingStrategy::Next() and CommitPolicy::OnRead,
 * subsequent polls resume after that offset. Use distinct identifiers for
 * independent reading positions.
 *
 * Group polls require the current client to join the group and own the
 * requested partition.
 *
 * @code{.cpp}
 * const auto polled{client.PollMessages(
 *     iggy::Consumer::Single(iggy::Identifier::String("my-consumer")),
 *     stream, topic, 0,
 *     iggy::PollingStrategy::Next(),
 *     iggy::PollOptions().SetCount(10).SetCommit(iggy::CommitPolicy::OnRead))};
 * @endcode
 */
class Consumer final {
  public:
    /** @brief Selects an individual consumer or consumer-group identity. */
    enum class Kind : std::uint8_t { Single, Group };

    /**
     * @brief Identifies an individual consumer.
     * @param id Consumer ID or name.
     * @return Individual consumer identity.
     */
    static Consumer Single(Identifier id) { return Consumer(Kind::Single, std::move(id)); }

    /**
     * @brief Identifies a consumer group.
     * @param id Consumer group ID or name.
     * @return Consumer group identity.
     */
    static Consumer Group(Identifier id) { return Consumer(Kind::Group, std::move(id)); }

    /**
     * @brief Returns the kind of consumer represented by this value.
     * @return Kind::Single for an individual consumer or Kind::Group for a
     *         consumer group.
     */
    [[nodiscard]] Kind Type() const noexcept { return kind_; }

    /**
     * @brief Returns the consumer or consumer group identifier.
     * @return Identifier owned by this value. The reference remains valid while
     *         this Consumer remains alive.
     */
    [[nodiscard]] const Identifier &Id() const noexcept { return id_; }

  private:
    Consumer(Kind kind, Identifier id) : kind_(kind), id_(std::move(id)) {}

    [[nodiscard]] ffi::Consumer ToFfi() const {
        ffi::Consumer consumer{};
        consumer.kind = kind_ == Kind::Single ? ffi::ConsumerKind::Consumer : ffi::ConsumerKind::ConsumerGroup;
        consumer.id   = id_.ToFfi();
        return consumer;
    }

    friend class IggyBlockingClient;

    Kind kind_;
    Identifier id_;
};

/**
 * @brief Snapshot of a consumer offset and its partition state.
 *
 * GetConsumerOffset() returns this value for an individual consumer or a
 * consumer group. Both offsets can change after the request completes. The
 * stored offset changes through explicit stores or deletes and automatic
 * commits.
 */
class ConsumerOffsetInfo final {
  public:
    /**
     * @brief Returns the partition associated with the stored offset.
     * @return Numeric partition ID.
     */
    [[nodiscard]] std::uint32_t PartitionId() const noexcept { return partition_id_; }

    /**
     * @brief Returns the partition's current message offset.
     * @return Current message offset observed by the server for this request.
     */
    [[nodiscard]] std::uint64_t CurrentOffset() const noexcept { return current_offset_; }

    /**
     * @brief Returns the offset stored for the consumer identity.
     * @return Stored consumer offset observed by the server for this request.
     */
    [[nodiscard]] std::uint64_t StoredOffset() const noexcept { return stored_offset_; }

  private:
    ConsumerOffsetInfo(std::uint32_t partition_id, std::uint64_t current_offset, std::uint64_t stored_offset)
        : partition_id_(partition_id), current_offset_(current_offset), stored_offset_(stored_offset) {}

    static ConsumerOffsetInfo FromFfi(ffi::ConsumerOffsetInfo offset);

    friend class IggyBlockingClient;

    std::uint32_t partition_id_;
    std::uint64_t current_offset_;
    std::uint64_t stored_offset_;
};

/**
 * @brief Type tag for a HeaderField payload.
 *
 * Specifies how a HeaderField payload is encoded. Each field stores a type tag
 * and its corresponding bytes. Raw and string payloads contain between 1 and
 * 255 bytes, and string payloads must contain valid UTF-8. A boolean is one
 * byte containing either 0 or 1. Integers use their exact natural width and
 * little-endian byte order; signed integers use two's-complement
 * representation. Floating-point values use little-endian IEEE 754 binary32
 * or binary64 representation.
 */
enum class HeaderKind : std::uint8_t {
    Raw     = 1,   ///< Uninterpreted byte sequence.
    String  = 2,   ///< UTF-8 encoded text.
    Bool    = 3,   ///< Boolean encoded as one byte: 0 for false or 1 for true.
    Int8    = 4,   ///< One-byte signed integer.
    Int16   = 5,   ///< Two-byte signed integer.
    Int32   = 6,   ///< Four-byte signed integer.
    Int64   = 7,   ///< Eight-byte signed integer.
    Int128  = 8,   ///< Sixteen-byte signed integer.
    Uint8   = 9,   ///< One-byte unsigned integer.
    Uint16  = 10,  ///< Two-byte unsigned integer.
    Uint32  = 11,  ///< Four-byte unsigned integer.
    Uint64  = 12,  ///< Eight-byte unsigned integer.
    Uint128 = 13,  ///< Sixteen-byte unsigned integer.
    Float32 = 14,  ///< Four-byte IEEE 754 binary32 value.
    Float64 = 15,  ///< Eight-byte IEEE 754 binary64 value.
};

/**
 * @brief One typed header key or value.
 *
 * Create() preserves the supplied bytes without validating that they match the
 * specified type. Invalid key or value encodings are rejected when the client
 * sends a request.
 */
class HeaderField final {
  public:
    /**
     * @brief Creates a typed header field from wire-encoded bytes.
     * @param kind Type tag for @p value.
     * @param value Payload encoded according to @p kind.
     * @return Header field containing the supplied type and bytes.
     */
    static HeaderField Create(HeaderKind kind, std::vector<std::uint8_t> value) {
        return HeaderField(kind, std::move(value));
    }

    /**
     * @brief Creates a typed header field from a byte list.
     * @param kind Type tag for @p value.
     * @param value Payload encoded according to @p kind.
     * @return Header field containing the supplied type and bytes.
     */
    static HeaderField Create(HeaderKind kind, std::initializer_list<std::uint8_t> value) {
        return Create(kind, std::vector<std::uint8_t>(value));
    }

    /**
     * @brief Creates a typed header field by copying bytes from a string view.
     * @param kind Type tag for @p value.
     * @param value Bytes to copy into the field.
     * @return Header field containing the supplied type and bytes.
     * @note This overload does not validate that the bytes match @p kind or
     *       that a HeaderKind::String value contains valid UTF-8.
     */
    static HeaderField Create(HeaderKind kind, std::string_view value) {
        return HeaderField(kind, std::vector<std::uint8_t>(value.begin(), value.end()));
    }

    /**
     * @brief Returns the wire type of Value().
     * @return Header type tag.
     */
    [[nodiscard]] HeaderKind Kind() const noexcept { return kind_; }

    /**
     * @brief Returns bytes owned by this field.
     * @return Payload encoded according to Kind().
     */
    [[nodiscard]] const std::vector<std::uint8_t> &Value() const noexcept { return value_; }

  private:
    HeaderField(HeaderKind kind, std::vector<std::uint8_t> value) : kind_(kind), value_(std::move(value)) {}

    static HeaderField FromFfi(ffi::HeaderField field);

    friend class HeaderEntry;

    HeaderKind kind_;
    std::vector<std::uint8_t> value_;
};

/**
 * @brief One typed header key-value pair.
 *
 * Topic options and message user headers use the same typed key-value format.
 */
class HeaderEntry final {
  public:
    /**
     * @brief Creates a header entry from its typed key and value.
     * @param key Typed entry key.
     * @param value Typed entry value.
     * @return Header entry containing @p key and @p value.
     */
    static HeaderEntry Create(HeaderField key, HeaderField value) {
        return HeaderEntry(std::move(key), std::move(value));
    }

    /**
     * @brief Returns the typed key.
     * @return Key owned by this entry.
     */
    [[nodiscard]] const HeaderField &Key() const noexcept { return key_; }

    /**
     * @brief Returns the typed value.
     * @return Value owned by this entry.
     */
    [[nodiscard]] const HeaderField &Value() const noexcept { return value_; }

  private:
    HeaderEntry(HeaderField key, HeaderField value) : key_(std::move(key)), value_(std::move(value)) {}

    static HeaderEntry FromFfi(ffi::HeaderEntry entry);

    friend class IggyMessagePolled;
    friend class ResourceOptions;

    HeaderField key_;
    HeaderField value_;
};

/**
 * @brief Message payload and user headers prepared for sending.
 *
 * Create() owns the supplied payload and headers. Validation is deferred until
 * the message is sent. A valid payload contains between 0 and 64,000,000 bytes,
 * and the encoded user headers occupy no more than 100,000 bytes. Header keys
 * must be unique. Header insertion order is not preserved during transmission;
 * headers are ordered by their typed keys.
 *
 * The message ID is application-defined and defaults to zero. IDs do not need
 * to be unique.
 */
class IggyMessageToSend final {
  public:
    /**
     * @brief Creates a message for a send operation.
     * @param payload Binary message payload.
     * @param user_headers Optional typed user headers. Keys must be unique.
     * @param id Application-defined message ID.
     * @return Message owning @p payload and @p user_headers.
     * @note Payload and header constraints are validated when the message is
     *       sent, not by this function.
     */
    static IggyMessageToSend Create(std::string_view payload,
                                    std::vector<HeaderEntry> user_headers = {},
                                    absl::uint128 id                      = 0) {
        return Create(std::vector<std::uint8_t>(payload.begin(), payload.end()), std::move(user_headers), id);
    }

    /**
     * @brief Creates a message, taking ownership of the payload and headers.
     * @param payload Binary message payload. Move it to avoid a copy.
     * @param user_headers Optional typed user headers. Keys must be unique.
     * @param id Application-defined message ID.
     * @return Message owning @p payload and @p user_headers.
     * @note Payload and header constraints are validated when the message is sent.
     */
    static IggyMessageToSend Create(std::vector<std::uint8_t> payload,
                                    std::vector<HeaderEntry> user_headers = {},
                                    absl::uint128 id                      = 0) {
        return IggyMessageToSend(id, std::move(payload), std::move(user_headers));
    }

    /**
     * @brief Creates a message from a byte list.
     * @param payload Binary message payload.
     * @param user_headers Optional typed user headers. Keys must be unique.
     * @param id Application-defined message ID.
     * @return Message owning the payload bytes and @p user_headers.
     * @note Payload and header constraints are validated when the message is sent.
     */
    static IggyMessageToSend Create(std::initializer_list<std::uint8_t> payload,
                                    std::vector<HeaderEntry> user_headers = {},
                                    absl::uint128 id                      = 0) {
        return Create(std::vector<std::uint8_t>(payload), std::move(user_headers), id);
    }

    /**
     * @brief Returns the application-defined message ID.
     * @return Message ID supplied to Create(), or zero when omitted.
     */
    [[nodiscard]] absl::uint128 Id() const noexcept { return id_; }

    /**
     * @brief Returns the binary message payload.
     * @return Payload owned by this value. The reference remains valid while
     *         this IggyMessageToSend remains alive.
     */
    [[nodiscard]] const std::vector<std::uint8_t> &Payload() const noexcept { return payload_; }

    /**
     * @brief Returns the typed user headers.
     * @return Headers owned by this value in their original insertion order.
     *         The reference remains valid while this IggyMessageToSend remains
     *         alive.
     */
    [[nodiscard]] const std::vector<HeaderEntry> &UserHeaders() const noexcept { return user_headers_; }

  private:
    IggyMessageToSend(absl::uint128 id, std::vector<std::uint8_t> payload, std::vector<HeaderEntry> user_headers)
        : id_(id), payload_(std::move(payload)), user_headers_(std::move(user_headers)) {}

    friend class IggyBlockingClient;

    absl::uint128 id_;
    std::vector<std::uint8_t> payload_;
    std::vector<HeaderEntry> user_headers_;
};

/**
 * @brief Message and metadata returned by a poll operation.
 *
 * This value owns its payload and decoded user headers. Header entries are
 * returned in their encoded order. Malformed encoded headers are reported as
 * an empty collection rather than making the message unreadable.
 */
class IggyMessagePolled final {
  public:
    /**
     * @brief Returns the stored message checksum.
     * @return Checksum covering the message fields after the checksum field.
     */
    [[nodiscard]] std::uint64_t Checksum() const noexcept { return checksum_; }

    /**
     * @brief Returns the stored message ID.
     * @return Supplied message ID, or a generated ID when a zero ID was
     *         replaced by the Rust SDK for a binary send or by the server
     *         for an HTTP send. The original C++ input object is not modified.
     */
    [[nodiscard]] absl::uint128 Id() const noexcept { return id_; }

    /**
     * @brief Returns the message offset within its partition.
     * @return Offset assigned by the server.
     */
    [[nodiscard]] std::uint64_t Offset() const noexcept { return offset_; }

    /**
     * @brief Returns the timestamp assigned when the message was stored.
     * @return Server timestamp in microseconds since the Unix epoch.
     */
    [[nodiscard]] std::uint64_t Timestamp() const noexcept { return timestamp_; }

    /**
     * @brief Returns the timestamp recorded when the message was created.
     * @return Origin timestamp in microseconds since the Unix epoch.
     */
    [[nodiscard]] std::uint64_t OriginTimestamp() const noexcept { return origin_timestamp_; }

    /**
     * @brief Returns the encoded size of the user-header section.
     * @return Encoded user-header length in bytes.
     */
    [[nodiscard]] std::uint32_t UserHeadersLength() const noexcept { return user_headers_length_; }

    /**
     * @brief Returns the payload length recorded in the message header.
     * @return Payload length in bytes.
     */
    [[nodiscard]] std::uint32_t PayloadLength() const noexcept { return payload_length_; }

    /**
     * @brief Returns the message header's reserved field.
     * @return Reserved value, currently zero.
     */
    [[nodiscard]] std::uint64_t Reserved() const noexcept { return reserved_; }

    /**
     * @brief Returns a non-owning zero-copy view of the binary message payload.
     *
     * Each IggyMessagePolled (and consumer ReceivedMessage) retains shared
     * ownership of the entire backing poll batch reply (and over IPC, its
     * iceoryx2 chunk). Applications that retain individual messages should copy
     * the payload with PayloadCopy() rather than keeping the message alive.
     *
     * Avoid binding `auto p = ...Messages()[0].Payload();` on a temporary
     * PolledMessages, because the returned span does not extend the message's
     * lifetime. Use PayloadCopy() when you need an owning vector.
     *
     * @return Span viewing payload bytes owned by the backing batch or message
     *         handle. Valid for as long as this IggyMessagePolled (or any copy
     *         or moved-from instance of it) remains alive, even after its
     *         PolledMessages is destroyed.
     */
    [[nodiscard]] std::span<const std::uint8_t> Payload() const noexcept { return payload_; }

    /**
     * @brief Returns an owned copy of the binary message payload.
     *
     * Use this when retaining payload bytes past the message's lifetime or
     * without holding the entire backing poll batch reply (and any IPC chunk).
     */
    [[nodiscard]] std::vector<std::uint8_t> PayloadCopy() const { return {payload_.begin(), payload_.end()}; }

    /**
     * @brief Returns the decoded typed user headers.
     * @return Headers owned by this value in their encoded order. The reference
     *         remains valid while this IggyMessagePolled remains alive.
     */
    [[nodiscard]] const std::vector<HeaderEntry> &UserHeaders() const noexcept { return user_headers_; }

    IggyMessagePolled(const IggyMessagePolled &)            = default;
    IggyMessagePolled &operator=(const IggyMessagePolled &) = default;
    ~IggyMessagePolled()                                    = default;

    /**
     * @brief Move constructor that keeps shared payload ownership in the source.
     *
     * Retaining the shared owner ensures any payload span previously obtained
     * from the moved-from message remains valid even after the destination is
     * destroyed.
     */
    IggyMessagePolled(IggyMessagePolled &&other) noexcept
        : checksum_(other.checksum_),
          id_(other.id_),
          offset_(other.offset_),
          timestamp_(other.timestamp_),
          origin_timestamp_(other.origin_timestamp_),
          user_headers_length_(other.user_headers_length_),
          payload_length_(other.payload_length_),
          reserved_(other.reserved_),
          owner_(other.owner_),
          payload_(other.payload_),
          user_headers_(std::move(other.user_headers_)) {}

    /**
     * @brief Move assignment that keeps shared payload ownership in the source.
     */
    IggyMessagePolled &operator=(IggyMessagePolled &&other) noexcept {
        if (this != &other) {
            checksum_            = other.checksum_;
            id_                  = other.id_;
            offset_              = other.offset_;
            timestamp_           = other.timestamp_;
            origin_timestamp_    = other.origin_timestamp_;
            user_headers_length_ = other.user_headers_length_;
            payload_length_      = other.payload_length_;
            reserved_            = other.reserved_;
            owner_               = other.owner_;
            payload_             = other.payload_;
            user_headers_        = std::move(other.user_headers_);
        }
        return *this;
    }

  private:
    IggyMessagePolled(std::uint64_t checksum,
                      absl::uint128 id,
                      std::uint64_t offset,
                      std::uint64_t timestamp,
                      std::uint64_t origin_timestamp,
                      std::uint32_t user_headers_length,
                      std::uint32_t payload_length,
                      std::uint64_t reserved,
                      std::shared_ptr<const void> owner,
                      std::span<const std::uint8_t> payload,
                      std::vector<HeaderEntry> user_headers)
        : checksum_(checksum),
          id_(id),
          offset_(offset),
          timestamp_(timestamp),
          origin_timestamp_(origin_timestamp),
          user_headers_length_(user_headers_length),
          payload_length_(payload_length),
          reserved_(reserved),
          owner_(std::move(owner)),
          payload_(payload),
          user_headers_(std::move(user_headers)) {}

    static IggyMessagePolled FromHeaderSlice(const ffi::PolledMessageHeader &header,
                                             std::shared_ptr<const void> owner,
                                             rust::Slice<const std::uint8_t> payload,
                                             rust::Vec<ffi::HeaderEntry> user_headers);

    friend class IggyBlockingClient;
    friend class PolledMessages;
    friend class ReceivedMessage;
    friend class GeoReceivedMessage;

    std::uint64_t checksum_;
    absl::uint128 id_;
    std::uint64_t offset_;
    std::uint64_t timestamp_;
    std::uint64_t origin_timestamp_;
    std::uint32_t user_headers_length_;
    std::uint32_t payload_length_;
    std::uint64_t reserved_;
    std::shared_ptr<const void> owner_;
    std::span<const std::uint8_t> payload_;
    std::vector<HeaderEntry> user_headers_;
};

/**
 * @brief Options recorded for a stream, topic, or user.
 *
 * Explicit() contains values a client supplied at creation or in a later
 * update. Derived() contains values the server filled in: defaults resolved
 * at admission, values restored by a reset, and the read-only stream
 * encryption projections. Key material is never returned.
 *
 * This is a response-only model returned by Options(). Use
 * TopicCreateOptions, StreamCreateOptions, or UserCreateOptions to configure a
 * new resource.
 */
class ResourceOptions final {
  public:
    /**
     * @brief Returns entries supplied explicitly at resource creation.
     * @return Explicit entries as map from option name to typed value.
     */
    [[nodiscard]] const std::map<std::string, HeaderField> &Explicit() const noexcept { return explicit_; }

    /**
     * @brief Returns entries the server filled in.
     * @return Derived entries as map from option name to typed value.
     */
    [[nodiscard]] const std::map<std::string, HeaderField> &Derived() const noexcept { return derived_; }

  private:
    ResourceOptions(std::map<std::string, HeaderField> explicit_entries,
                    std::map<std::string, HeaderField> derived_entries)
        : explicit_(std::move(explicit_entries)), derived_(std::move(derived_entries)) {}

    static ResourceOptions FromFfi(rust::Vec<ffi::HeaderEntry> explicit_entries,
                                   rust::Vec<ffi::HeaderEntry> derived_entries);

    friend class IggyBlockingClient;
    friend class Topic;
    friend class TopicDetails;
    friend class Stream;
    friend class StreamDetails;
    friend class UserInfo;
    friend class UserInfoDetails;
    friend class MetadataStreamChange;
    friend class MetadataTopicChange;
    friend class MetadataTopicItem;
    friend class MetadataUserChange;

    std::map<std::string, HeaderField> explicit_;
    std::map<std::string, HeaderField> derived_;
};

/**
 * @brief Snapshot of basic user metadata.
 *
 * GetUsers() returns one value for each user visible to the caller. This
 * summary omits permissions. User IDs remain assigned to the same user until
 * that user is deleted. CreatedAt() is expressed in microseconds since the
 * Unix epoch.
 */
class UserInfo final {
  public:
    /**
     * @brief Returns the server-assigned numeric user ID.
     * @return Numeric user ID.
     */
    [[nodiscard]] std::uint32_t Id() const noexcept { return id_; }

    /**
     * @brief Returns the creation timestamp.
     * @return Timestamp in microseconds since the Unix epoch.
     */
    [[nodiscard]] std::uint64_t CreatedAt() const noexcept { return created_at_; }

    /**
     * @brief Returns whether the user is active or inactive.
     * @return Current user status observed for this request.
     */
    [[nodiscard]] UserStatus Status() const noexcept { return status_; }

    /**
     * @brief Returns the unique user name.
     * @return Name owned by this value.
     */
    [[nodiscard]] const std::string &Username() const noexcept { return username_; }

    /**
     * @brief Returns user options and their provenance.
     * @return Options owned by this value.
     */
    [[nodiscard]] const ResourceOptions &Options() const noexcept { return options_; }

  private:
    UserInfo(std::uint32_t id,
             std::uint64_t created_at,
             UserStatus status,
             std::string username,
             ResourceOptions options)
        : id_(id),
          created_at_(created_at),
          status_(status),
          username_(std::move(username)),
          options_(std::move(options)) {}

    static UserInfo FromFfi(ffi::UserInfo user);

    friend class IggyBlockingClient;
    friend class UsersPage;

    std::uint32_t id_;
    std::uint64_t created_at_;
    UserStatus status_;
    std::string username_;
    ResourceOptions options_;
};

/**
 * @brief Snapshot of user metadata and assigned permissions.
 *
 * GetUser() and CreateUser() return this detailed form. Permissions() is empty
 * when the user has no permission object. An engaged Permissions value can
 * still contain no enabled grants.
 */
class UserInfoDetails final {
  public:
    /**
     * @brief Returns the server-assigned numeric user ID.
     * @return Numeric user ID.
     */
    [[nodiscard]] std::uint32_t Id() const noexcept { return id_; }

    /**
     * @brief Returns the creation timestamp.
     * @return Timestamp in microseconds since the Unix epoch.
     */
    [[nodiscard]] std::uint64_t CreatedAt() const noexcept { return created_at_; }

    /**
     * @brief Returns whether the user is active or inactive.
     * @return Current user status observed for this request.
     */
    [[nodiscard]] UserStatus Status() const noexcept { return status_; }

    /**
     * @brief Returns the unique user name.
     * @return Name owned by this value.
     */
    [[nodiscard]] const std::string &Username() const noexcept { return username_; }

    /**
     * @brief Returns the user's explicit permission assignment.
     * @return Empty when no permission object is assigned; otherwise the
     *         permissions owned by this value.
     */
    [[nodiscard]] const std::optional<::iggy::Permissions> &Permissions() const noexcept { return permissions_; }

    /**
     * @brief Returns user options and their provenance.
     * @return Options owned by this value.
     */
    [[nodiscard]] const ResourceOptions &Options() const noexcept { return options_; }

  private:
    UserInfoDetails(std::uint32_t id,
                    std::uint64_t created_at,
                    UserStatus status,
                    std::string username,
                    std::optional<::iggy::Permissions> permissions,
                    ResourceOptions options)
        : id_(id),
          created_at_(created_at),
          status_(status),
          username_(std::move(username)),
          permissions_(std::move(permissions)),
          options_(std::move(options)) {}

    static UserInfoDetails FromFfi(ffi::UserInfoDetails user);

    friend class IggyBlockingClient;

    std::uint32_t id_;
    std::uint64_t created_at_;
    UserStatus status_;
    std::string username_;
    std::optional<::iggy::Permissions> permissions_;
    ResourceOptions options_;
};

/**
 * @brief Snapshot of one personal access token's metadata.
 *
 * GetPersonalAccessTokens() returns one value for each token owned by the
 * caller. The secret token string is never included. Expiry() is expressed
 * in microseconds since the Unix epoch and is empty when the token never
 * expires.
 */
class PersonalAccessTokenInfo final {
  public:
    /**
     * @brief Returns the token name.
     * @return The name the token was created with.
     */
    [[nodiscard]] const std::string &Name() const noexcept { return name_; }

    /**
     * @brief Returns the expiry timestamp.
     * @return Timestamp in microseconds since the Unix epoch, or empty when the token never expires.
     */
    [[nodiscard]] std::optional<std::uint64_t> Expiry() const noexcept { return expires_at_; }

  private:
    PersonalAccessTokenInfo(std::string name, std::optional<std::uint64_t> expires_at)
        : name_(std::move(name)), expires_at_(expires_at) {}

    static PersonalAccessTokenInfo FromFfi(ffi::PersonalAccessTokenInfo token);

    friend class IggyBlockingClient;

    std::string name_;
    std::optional<std::uint64_t> expires_at_;
};

/**
 * @brief What a topic is, fixed at creation.
 */
enum class TopicType : std::uint8_t {
    Normal,  ///< Its messages stay in this cluster.
    Geo,     ///< Its messages also become readable in the other datacenters.
};

constexpr std::string_view to_string(const TopicType topic_type) {
    switch (topic_type) {
        case TopicType::Normal:
            return "normal";
        case TopicType::Geo:
            return "geo";
    }
    throw std::invalid_argument("Unknown topic type");
}

/**
 * @brief How a geo topic writes its messages, fixed at creation.
 */
enum class GeoMode : std::uint8_t {
    Geo,        ///< A batch goes to the object store before it commits.
    GeoTiered,  ///< A batch is replicated first, and sealed segments are uploaded later.
    GeoLink,    ///< A batch is replicated first, and the other datacenters pull it over a link.
};

constexpr std::string_view to_string(const GeoMode geo_mode) {
    switch (geo_mode) {
        case GeoMode::Geo:
            return "geo";
        case GeoMode::GeoTiered:
            return "geo_tiered";
        case GeoMode::GeoLink:
            return "geo_link";
    }
    throw std::invalid_argument("Unknown geo mode");
}

/**
 * @brief Snapshot of one topic's metadata and aggregate statistics.
 *
 * GetStream() returns one of these values for each observed topic. It owns its
 * name and option data.
 *
 * The value describes the topic state observed by the server for one request.
 * It is not a live view. SizeBytes(), MessagesCount(), and PartitionsCount()
 * can become stale immediately after the request completes when another client
 * changes the topic.
 *
 * Use GetTopic() to retrieve partition summaries. Topic IDs identify a topic
 * within its stream for its lifetime and remain stable when it is renamed.
 * CreatedAt() is the server timestamp, in microseconds, recorded when the
 * topic was created.
 */
class Topic final {
  public:
    /**
     * @brief Returns the numeric topic ID assigned within its stream.
     * @return Numeric topic ID.
     */
    [[nodiscard]] std::uint32_t Id() const noexcept { return id_; }

    /**
     * @brief Returns the server creation timestamp.
     * @return Timestamp in microseconds.
     */
    [[nodiscard]] std::uint64_t CreatedAt() const noexcept { return created_at_; }

    /**
     * @brief Returns the topic name.
     * @return Name owned by this value.
     */
    [[nodiscard]] const std::string &Name() const noexcept { return name_; }

    /**
     * @brief Returns the aggregate retained topic size.
     * @return Size in bytes.
     */
    [[nodiscard]] std::uint64_t SizeBytes() const noexcept { return size_bytes_; }

    /**
     * @brief Returns the message retention resolved from the topic options.
     * @return Retention value in microseconds or a protocol sentinel.
     */
    [[nodiscard]] std::uint64_t MessageExpiry() const noexcept { return message_expiry_; }

    /**
     * @brief Returns the storage compression algorithm resolved from the topic
     *        options.
     * @return Algorithm name owned by this value.
     */
    [[nodiscard]] const std::string &CompressionAlgorithm() const noexcept { return compression_algorithm_; }

    /**
     * @brief Returns the maximum retained topic size resolved from the topic
     *        options.
     * @return Maximum size in bytes.
     */
    [[nodiscard]] std::uint64_t MaxTopicSize() const noexcept { return max_topic_size_; }

    /**
     * @brief Returns what the topic is, fixed at creation.
     * @return TopicType::Geo for a geo topic, TopicType::Normal otherwise.
     */
    [[nodiscard]] ::iggy::TopicType TopicType() const noexcept { return topic_type_; }

    /**
     * @brief Returns how a geo topic writes its messages, fixed at creation.
     * @return Geo mode, or `std::nullopt` for a normal topic.
     */
    [[nodiscard]] std::optional<::iggy::GeoMode> GeoMode() const noexcept { return geo_mode_; }

    /**
     * @brief Returns the longest time a send to this geo topic waits for the
     *        upload of its fresh object to start.
     * @return Duration the topic sets, or `std::nullopt` when every node
     *         applies its `[tiered_storage] fresh_upload_interval`, and on a
     *         normal topic.
     */
    [[nodiscard]] std::optional<std::chrono::microseconds> FreshUploadInterval() const noexcept {
        return geo_durations_.fresh_upload_interval;
    }

    /**
     * @brief Returns the shortest time between two uploads of the positions
     *        that the offset stores of this geo topic's consumer groups wait
     *        for.
     * @return Duration the topic sets, zero when such a store answers at its
     *         local commit, or `std::nullopt` when every node applies its
     *         `[geo] consumer_offset_upload_interval`, and on a normal topic.
     */
    [[nodiscard]] std::optional<std::chrono::microseconds> ConsumerOffsetUploadInterval() const noexcept {
        return geo_durations_.consumer_offset_upload_interval;
    }

    /**
     * @brief Returns how often a node uploads the changed positions of this
     *        geo topic's consumer groups.
     * @return Duration the topic sets, or `std::nullopt` when every node
     *         applies its `[geo] positions_publish_interval`, and on a normal
     *         topic.
     */
    [[nodiscard]] std::optional<std::chrono::microseconds> PositionsPublishInterval() const noexcept {
        return geo_durations_.positions_publish_interval;
    }

    /**
     * @brief Returns how long the tombstone and the objects of this geo topic
     *        stay in the object store after it is deleted.
     * @return Duration the topic sets, or `std::nullopt` when every node
     *         applies its `[geo] tombstone_grace`, and on a normal topic.
     */
    [[nodiscard]] std::optional<std::chrono::microseconds> TombstoneGrace() const noexcept {
        return geo_durations_.tombstone_grace;
    }

    /**
     * @brief Returns how long, after a node starts, the group polls of this
     *        geo topic wait for the positions of the geo peers.
     * @return Duration the topic sets, zero for no wait, or `std::nullopt`
     *         when every node applies its `[geo] positions_resume_timeout`, and
     *         on a normal topic.
     */
    [[nodiscard]] std::optional<std::chrono::microseconds> PositionsResumeTimeout() const noexcept {
        return geo_durations_.positions_resume_timeout;
    }

    /**
     * @brief Returns the longest wait between two long-term rewrites of a
     *        partition of this geo topic.
     * @return Duration the topic sets, or `std::nullopt` when every node
     *         applies its `[geo] long_term_rewrite_max_interval`, and on a
     *         normal topic.
     */
    [[nodiscard]] std::optional<std::chrono::microseconds> LongTermRewriteMaxInterval() const noexcept {
        return geo_durations_.long_term_rewrite_max_interval;
    }

    /**
     * @brief Returns the memory each node keeps for what this topic's reads
     *        fetch from the object store, divided between its partitions.
     * @return Bytes the topic sets, zero when it keeps none, or `std::nullopt`
     *         when every node applies its `[tiered_storage] read_cache_size`.
     */
    [[nodiscard]] std::optional<std::uint64_t> ReadCacheSize() const noexcept { return read_cache_.read_cache_size; }

    /**
     * @brief Returns the most bytes that readahead fetches in front of a
     *        sequential reader of this topic.
     * @return Bytes the topic sets, zero when readahead is off, or
     *         `std::nullopt` when every node applies its `[tiered_storage]
     *         read_ahead`.
     */
    [[nodiscard]] std::optional<std::uint64_t> ReadAhead() const noexcept { return read_cache_.read_ahead; }

    /**
     * @brief Returns the aggregate number of retained messages.
     * @return Message count.
     */
    [[nodiscard]] std::uint64_t MessagesCount() const noexcept { return messages_count_; }

    /**
     * @brief Returns the number of partitions belonging to this topic.
     * @return Partition count.
     */
    [[nodiscard]] std::uint32_t PartitionsCount() const noexcept { return partitions_count_; }

    /**
     * @brief Returns topic creation options and their admission provenance.
     * @return Options owned by this value.
     */
    [[nodiscard]] const ResourceOptions &Options() const noexcept { return options_; }

  private:
    Topic(std::uint32_t id,
          std::uint64_t created_at,
          std::string name,
          std::uint64_t size_bytes,
          std::uint64_t message_expiry,
          std::string compression_algorithm,
          std::uint64_t max_topic_size,
          ::iggy::TopicType topic_type,
          std::optional<::iggy::GeoMode> geo_mode,
          detail::GeoTopicDurations geo_durations,
          detail::TopicReadCache read_cache,
          std::uint64_t messages_count,
          std::uint32_t partitions_count,
          ResourceOptions options)
        : id_(id),
          created_at_(created_at),
          name_(std::move(name)),
          size_bytes_(size_bytes),
          message_expiry_(message_expiry),
          compression_algorithm_(std::move(compression_algorithm)),
          max_topic_size_(max_topic_size),
          topic_type_(topic_type),
          geo_mode_(geo_mode),
          geo_durations_(geo_durations),
          read_cache_(read_cache),
          messages_count_(messages_count),
          partitions_count_(partitions_count),
          options_(std::move(options)) {}

    static Topic FromFfi(ffi::Topic topic);

    friend class IggyBlockingClient;
    friend class StreamDetails;
    friend class TopicsPage;
    // The unit tests have no server to read a topic from, so they build one through this class.
    friend class TopicTestPeer;

    std::uint32_t id_;
    std::uint64_t created_at_;
    std::string name_;
    std::uint64_t size_bytes_;
    std::uint64_t message_expiry_;
    std::string compression_algorithm_;
    std::uint64_t max_topic_size_;
    ::iggy::TopicType topic_type_;
    std::optional<::iggy::GeoMode> geo_mode_;
    detail::GeoTopicDurations geo_durations_;
    detail::TopicReadCache read_cache_;
    std::uint64_t messages_count_;
    std::uint32_t partitions_count_;
    ResourceOptions options_;
};

/**
 * @brief Partition incarnation and consumer-group owner that
 *        Partition::Context() reports.
 *
 * A checkpoint keeps the context of its batch privately, and
 * IggyBlockingClient::StoreConsumerPosition() stores under it. The store then
 * fails instead of landing on a recreated partition or under a newer
 * consumer-group owner.
 */
class PartitionContext final {
  public:
    /**
     * @brief Creates a context from the values that Partition::Context()
     *        reports.
     * @param incarnation Creation revision of the partition. It changes when a
     *        deleted partition ID is created again.
     * @param owner_generation Consumer-group owner generation, or zero outside
     *        a consumer group.
     * @param metadata_op Metadata operation the context was captured at.
     */
    PartitionContext(std::uint64_t incarnation, std::uint64_t owner_generation, std::uint64_t metadata_op)
        : incarnation_(incarnation), owner_generation_(owner_generation), metadata_op_(metadata_op) {}

    /**
     * @brief Returns the creation revision of the partition.
     * @return Partition incarnation.
     */
    [[nodiscard]] std::uint64_t Incarnation() const noexcept { return incarnation_; }

    /**
     * @brief Returns the consumer-group owner generation.
     * @return Owner generation, or zero outside a consumer group.
     */
    [[nodiscard]] std::uint64_t OwnerGeneration() const noexcept { return owner_generation_; }

    /**
     * @brief Returns the metadata operation the context was captured at.
     * @return Metadata operation number.
     */
    [[nodiscard]] std::uint64_t MetadataOp() const noexcept { return metadata_op_; }

  private:
    static PartitionContext FromFfi(ffi::PartitionContext context);

    friend class Partition;
    friend class PolledMessages;
    friend class IggyBlockingClient;

    std::uint64_t incarnation_;
    std::uint64_t owner_generation_;
    std::uint64_t metadata_op_;
};

/**
 * @brief Partition metadata returned within TopicDetails.
 *
 * Represents the state of a partition when its topic was retrieved. This is a
 * snapshot, not a live view, so offsets and statistics can change after
 * GetTopic() returns.
 */
class Partition final {
  public:
    /**
     * @brief Returns the numeric partition ID within its topic.
     * @return Numeric partition ID.
     */
    [[nodiscard]] std::uint32_t Id() const noexcept { return id_; }

    /**
     * @brief Returns the server creation timestamp.
     * @return Timestamp in microseconds.
     */
    [[nodiscard]] std::uint64_t CreatedAt() const noexcept { return created_at_; }

    /**
     * @brief Returns the number of retained storage segments.
     * @return Segment count.
     */
    [[nodiscard]] std::uint32_t SegmentsCount() const noexcept { return segments_count_; }

    /**
     * @brief Returns the current server-observed message offset.
     * @return Current message offset.
     */
    [[nodiscard]] std::uint64_t CurrentOffset() const noexcept { return current_offset_; }

    /**
     * @brief Returns the retained partition size.
     * @return Size in bytes.
     */
    [[nodiscard]] std::uint64_t SizeBytes() const noexcept { return size_bytes_; }

    /**
     * @brief Returns the number of retained messages.
     * @return Message count.
     */
    [[nodiscard]] std::uint64_t MessagesCount() const noexcept { return messages_count_; }

    /**
     * @brief Returns the partition incarnation and the metadata operation the
     *        details were read at.
     * @return Context whose owner generation is zero, because topic details
     *         belong to no consumer group.
     */
    [[nodiscard]] PartitionContext Context() const noexcept { return context_; }

    /**
     * @brief Returns the nodes that store the partition.
     *
     * While one member is down, a write still commits if a quorum of the
     * others is in sync.
     * @return Node IDs in member order, owned by this value. The reference
     *         remains valid while this Partition remains alive.
     */
    [[nodiscard]] const std::vector<std::uint8_t> &Members() const noexcept { return members_; }

    /**
     * @brief Returns the members the partition's primary last reported in
     *        sync and that are up.
     * @return Node IDs among Members(), owned by this value. Empty until the
     *         primary first reports, and while no member that is up can lead
     *         the partition. The reference remains valid while this Partition
     *         remains alive.
     */
    [[nodiscard]] const std::vector<std::uint8_t> &InSyncMembers() const noexcept { return in_sync_members_; }

  private:
    Partition(std::uint32_t id,
              std::uint64_t created_at,
              std::uint32_t segments_count,
              std::uint64_t current_offset,
              std::uint64_t size_bytes,
              std::uint64_t messages_count,
              PartitionContext context,
              std::vector<std::uint8_t> members,
              std::vector<std::uint8_t> in_sync_members)
        : id_(id),
          created_at_(created_at),
          segments_count_(segments_count),
          current_offset_(current_offset),
          size_bytes_(size_bytes),
          messages_count_(messages_count),
          context_(context),
          members_(std::move(members)),
          in_sync_members_(std::move(in_sync_members)) {}

    static Partition FromFfi(ffi::Partition partition);

    friend class TopicDetails;
    friend class PartitionsPage;

    std::uint32_t id_;
    std::uint64_t created_at_;
    std::uint32_t segments_count_;
    std::uint64_t current_offset_;
    std::uint64_t size_bytes_;
    std::uint64_t messages_count_;
    PartitionContext context_;
    std::vector<std::uint8_t> members_;
    std::vector<std::uint8_t> in_sync_members_;
};

/**
 * @brief Snapshot of one topic's metadata, aggregate statistics, and partitions.
 *
 * GetTopic() returns this value. It owns its name, partition summaries, and
 * option data.
 *
 * The value describes the topic state observed by the server for one request.
 * It is not a live view. Its metadata and partition summaries can become stale
 * immediately after the request completes when another client changes the
 * topic.
 *
 * Topic IDs identify a topic within its stream for its lifetime and remain
 * stable when it is renamed. CreatedAt() is the server timestamp, in
 * microseconds, recorded when the topic was created.
 */
class TopicDetails final {
  public:
    /**
     * @brief Returns the numeric topic ID within its stream.
     * @return Numeric topic ID.
     */
    [[nodiscard]] std::uint32_t Id() const noexcept { return id_; }

    /**
     * @brief Returns the server creation timestamp.
     * @return Timestamp in microseconds.
     */
    [[nodiscard]] std::uint64_t CreatedAt() const noexcept { return created_at_; }

    /**
     * @brief Returns the topic name.
     * @return Name owned by this value.
     */
    [[nodiscard]] const std::string &Name() const noexcept { return name_; }

    /**
     * @brief Returns the aggregate retained topic size.
     * @return Size in bytes.
     */
    [[nodiscard]] std::uint64_t SizeBytes() const noexcept { return size_bytes_; }

    /**
     * @brief Returns the message retention resolved from the topic options.
     * @return Retention value in microseconds or a protocol sentinel.
     */
    [[nodiscard]] std::uint64_t MessageExpiry() const noexcept { return message_expiry_; }

    /**
     * @brief Returns the storage compression algorithm resolved from the topic
     *        options.
     * @return Algorithm name owned by this value.
     */
    [[nodiscard]] const std::string &CompressionAlgorithm() const noexcept { return compression_algorithm_; }

    /**
     * @brief Returns the maximum retained size resolved from the topic options.
     * @return Maximum size in bytes.
     */
    [[nodiscard]] std::uint64_t MaxTopicSize() const noexcept { return max_topic_size_; }

    /**
     * @brief Returns what the topic is, fixed at creation.
     * @return TopicType::Geo for a geo topic, TopicType::Normal otherwise.
     */
    [[nodiscard]] ::iggy::TopicType TopicType() const noexcept { return topic_type_; }

    /**
     * @brief Returns how a geo topic writes its messages, fixed at creation.
     * @return Geo mode, or `std::nullopt` for a normal topic.
     */
    [[nodiscard]] std::optional<::iggy::GeoMode> GeoMode() const noexcept { return geo_mode_; }

    /**
     * @brief Returns the longest time a send to this geo topic waits for the
     *        upload of its fresh object to start.
     * @return Duration the topic sets, or `std::nullopt` when every node
     *         applies its `[tiered_storage] fresh_upload_interval`, and on a
     *         normal topic.
     */
    [[nodiscard]] std::optional<std::chrono::microseconds> FreshUploadInterval() const noexcept {
        return geo_durations_.fresh_upload_interval;
    }

    /**
     * @brief Returns the shortest time between two uploads of the positions
     *        that the offset stores of this geo topic's consumer groups wait
     *        for.
     * @return Duration the topic sets, zero when such a store answers at its
     *         local commit, or `std::nullopt` when every node applies its
     *         `[geo] consumer_offset_upload_interval`, and on a normal topic.
     */
    [[nodiscard]] std::optional<std::chrono::microseconds> ConsumerOffsetUploadInterval() const noexcept {
        return geo_durations_.consumer_offset_upload_interval;
    }

    /**
     * @brief Returns how often a node uploads the changed positions of this
     *        geo topic's consumer groups.
     * @return Duration the topic sets, or `std::nullopt` when every node
     *         applies its `[geo] positions_publish_interval`, and on a normal
     *         topic.
     */
    [[nodiscard]] std::optional<std::chrono::microseconds> PositionsPublishInterval() const noexcept {
        return geo_durations_.positions_publish_interval;
    }

    /**
     * @brief Returns how long the tombstone and the objects of this geo topic
     *        stay in the object store after it is deleted.
     * @return Duration the topic sets, or `std::nullopt` when every node
     *         applies its `[geo] tombstone_grace`, and on a normal topic.
     */
    [[nodiscard]] std::optional<std::chrono::microseconds> TombstoneGrace() const noexcept {
        return geo_durations_.tombstone_grace;
    }

    /**
     * @brief Returns how long, after a node starts, the group polls of this
     *        geo topic wait for the positions of the geo peers.
     * @return Duration the topic sets, zero for no wait, or `std::nullopt`
     *         when every node applies its `[geo] positions_resume_timeout`, and
     *         on a normal topic.
     */
    [[nodiscard]] std::optional<std::chrono::microseconds> PositionsResumeTimeout() const noexcept {
        return geo_durations_.positions_resume_timeout;
    }

    /**
     * @brief Returns the longest wait between two long-term rewrites of a
     *        partition of this geo topic.
     * @return Duration the topic sets, or `std::nullopt` when every node
     *         applies its `[geo] long_term_rewrite_max_interval`, and on a
     *         normal topic.
     */
    [[nodiscard]] std::optional<std::chrono::microseconds> LongTermRewriteMaxInterval() const noexcept {
        return geo_durations_.long_term_rewrite_max_interval;
    }

    /**
     * @brief Returns the memory each node keeps for what this topic's reads
     *        fetch from the object store, divided between its partitions.
     * @return Bytes the topic sets, zero when it keeps none, or `std::nullopt`
     *         when every node applies its `[tiered_storage] read_cache_size`.
     */
    [[nodiscard]] std::optional<std::uint64_t> ReadCacheSize() const noexcept { return read_cache_.read_cache_size; }

    /**
     * @brief Returns the most bytes that readahead fetches in front of a
     *        sequential reader of this topic.
     * @return Bytes the topic sets, zero when readahead is off, or
     *         `std::nullopt` when every node applies its `[tiered_storage]
     *         read_ahead`.
     */
    [[nodiscard]] std::optional<std::uint64_t> ReadAhead() const noexcept { return read_cache_.read_ahead; }

    /**
     * @brief Returns the aggregate number of retained messages.
     * @return Message count.
     */
    [[nodiscard]] std::uint64_t MessagesCount() const noexcept { return messages_count_; }

    /**
     * @brief Returns the number of partitions belonging to this topic.
     * @return Partition count.
     */
    [[nodiscard]] std::uint32_t PartitionsCount() const noexcept { return partitions_count_; }

    /**
     * @brief Returns one summary for each partition in the topic.
     *
     * The summaries do not include segment metadata, messages, consumer
     * offsets, or consumer-group membership.
     * @return Partition summaries owned by this value.
     */
    [[nodiscard]] const std::vector<Partition> &Partitions() const noexcept { return partitions_; }

    /**
     * @brief Returns topic creation options and their admission provenance.
     * @return Options owned by this value.
     */
    [[nodiscard]] const ResourceOptions &Options() const noexcept { return options_; }

  private:
    TopicDetails(std::uint32_t id,
                 std::uint64_t created_at,
                 std::string name,
                 std::uint64_t size_bytes,
                 std::uint64_t message_expiry,
                 std::string compression_algorithm,
                 std::uint64_t max_topic_size,
                 ::iggy::TopicType topic_type,
                 std::optional<::iggy::GeoMode> geo_mode,
                 detail::GeoTopicDurations geo_durations,
                 detail::TopicReadCache read_cache,
                 std::uint64_t messages_count,
                 std::uint32_t partitions_count,
                 std::vector<Partition> partitions,
                 ResourceOptions options)
        : id_(id),
          created_at_(created_at),
          name_(std::move(name)),
          size_bytes_(size_bytes),
          message_expiry_(message_expiry),
          compression_algorithm_(std::move(compression_algorithm)),
          max_topic_size_(max_topic_size),
          topic_type_(topic_type),
          geo_mode_(geo_mode),
          geo_durations_(geo_durations),
          read_cache_(read_cache),
          messages_count_(messages_count),
          partitions_count_(partitions_count),
          partitions_(std::move(partitions)),
          options_(std::move(options)) {}

    static TopicDetails FromFfi(ffi::TopicDetails topic);

    friend class IggyBlockingClient;
    // The unit tests have no server to read a topic from, so they build one through this class.
    friend class TopicTestPeer;

    std::uint32_t id_;
    std::uint64_t created_at_;
    std::string name_;
    std::uint64_t size_bytes_;
    std::uint64_t message_expiry_;
    std::string compression_algorithm_;
    std::uint64_t max_topic_size_;
    ::iggy::TopicType topic_type_;
    std::optional<::iggy::GeoMode> geo_mode_;
    detail::GeoTopicDurations geo_durations_;
    detail::TopicReadCache read_cache_;
    std::uint64_t messages_count_;
    std::uint32_t partitions_count_;
    std::vector<Partition> partitions_;
    ResourceOptions options_;
};

/**
 * @brief Who chose a stream's at-rest data key.
 *
 * Reads report the source and fingerprints of a stream's key, never the key
 * itself.
 */
enum class StreamEncryptionSource : std::uint8_t {
    None   = 0,  ///< The stream is stored as plaintext for life.
    Stream = 1,  ///< The client supplied the key at creation.
    Server = 2,  ///< The server generated the key at creation.
};

constexpr std::string_view to_string(const StreamEncryptionSource source) {
    switch (source) {
        case StreamEncryptionSource::None:
            return "none";
        case StreamEncryptionSource::Stream:
            return "stream";
        case StreamEncryptionSource::Server:
            return "server";
    }
    throw std::invalid_argument("Unknown stream encryption source");
}

/**
 * @brief Snapshot of one stream's metadata and aggregate statistics.
 *
 * CreateStream() and GetStream() return this value.
 *
 * The value describes the stream state observed by the server for one request.
 * It is not a live view or an atomic snapshot of later stream, topic, or
 * message activity. SizeBytes(), MessagesCount(), TopicsCount(), and Topics()
 * can become stale immediately after the request completes when another client
 * changes the stream.
 *
 * A newly created stream has no topics or messages, so CreateStream() returns
 * zero for SizeBytes(), MessagesCount(), and TopicsCount(), with an empty
 * Topics() collection. GetStream() returns the same aggregate fields and one
 * Topic summary for each observed topic.
 *
 * Stream IDs identify a stream for its lifetime and remain stable when it is
 * renamed. CreatedAt() is the server timestamp, in microseconds, recorded when
 * the stream was created.
 */
class StreamDetails final {
  public:
    /**
     * @brief Returns the numeric ID assigned by the server.
     *
     * This value can be passed to GetStream() while the stream exists. It is
     * unchanged by a stream rename.
     * @return Numeric stream ID.
     */
    [[nodiscard]] std::uint32_t Id() const noexcept { return id_; }

    /**
     * @brief Returns the server-recorded creation timestamp.
     * @return Timestamp in microseconds.
     */
    [[nodiscard]] std::uint64_t CreatedAt() const noexcept { return created_at_; }

    /**
     * @brief Returns the unique stream name observed by the server.
     * @return Reference owned by this value. It remains valid until this
     *         StreamDetails object is modified or destroyed.
     */
    [[nodiscard]] const std::string &Name() const noexcept { return name_; }

    /**
     * @brief Returns the aggregate retained size of all stream topics.
     * @return Size in bytes observed by the server for this request.
     */
    [[nodiscard]] std::uint64_t SizeBytes() const noexcept { return size_bytes_; }

    /**
     * @brief Returns the aggregate number of messages in all stream topics.
     * @return Message count observed by the server for this request.
     */
    [[nodiscard]] std::uint64_t MessagesCount() const noexcept { return messages_count_; }

    /**
     * @brief Returns the number of topics belonging to the stream.
     * @return Topic count observed by the server for this request.
     */
    [[nodiscard]] std::uint32_t TopicsCount() const noexcept { return topics_count_; }

    /**
     * @brief Returns the topic summaries observed by the server.
     * @return Topic values owned by this StreamDetails object.
     */
    [[nodiscard]] const std::vector<Topic> &Topics() const noexcept { return topics_; }

    /**
     * @brief Returns stream options and their provenance.
     *
     * Derived() carries the read-only encryption projections. Key material is
     * never returned.
     * @return Options owned by this value.
     */
    [[nodiscard]] const ResourceOptions &Options() const noexcept { return options_; }

    /**
     * @brief Returns who chose the stream's at-rest key.
     * @return Key source. A plaintext stream reports
     *         StreamEncryptionSource::None. `std::nullopt` means the read
     *         carried no source entry or one this SDK build does not know.
     */
    [[nodiscard]] std::optional<StreamEncryptionSource> EncryptionKeySource() const noexcept {
        return encryption_key_source_;
    }

    /**
     * @brief Returns the fingerprint of the stream's key.
     *
     * The value is 16 lowercase hex characters. Compare it with
     * EncryptionKeyFingerprint() of a key you hold to check which key the
     * stream uses.
     * @return Fingerprint, or `std::nullopt` for a plaintext stream.
     */
    [[nodiscard]] const std::optional<std::string> &EncryptionKeyFingerprint() const noexcept {
        return encryption_key_fingerprint_;
    }

    /**
     * @brief Returns the fingerprints of the server keys that wrap the
     *        stream's key.
     * @return One fingerprint outside a server key rotation, empty for a
     *         plaintext stream.
     */
    [[nodiscard]] const std::vector<std::string> &EncryptionKekFingerprints() const noexcept {
        return encryption_kek_fingerprints_;
    }

    /**
     * @brief Returns the geo origin whose topics this shadow stream serves.
     *
     * A shadow stream holds the geo topics of another datacenter and takes no
     * writes: a write to it fails with Kind() shadow_stream_read_only (1021).
     * @return Origin name such as `dc-a`, or `std::nullopt` for any stream
     *         that is not a shadow stream.
     */
    [[nodiscard]] const std::optional<std::string> &ShadowOrigin() const noexcept { return shadow_origin_; }

  private:
    StreamDetails(std::uint32_t id,
                  std::uint64_t created_at,
                  std::string name,
                  std::uint64_t size_bytes,
                  std::uint64_t messages_count,
                  std::uint32_t topics_count,
                  std::vector<Topic> topics,
                  ResourceOptions options,
                  std::optional<StreamEncryptionSource> encryption_key_source,
                  std::optional<std::string> encryption_key_fingerprint,
                  std::vector<std::string> encryption_kek_fingerprints,
                  std::optional<std::string> shadow_origin)
        : id_(id),
          created_at_(created_at),
          name_(std::move(name)),
          size_bytes_(size_bytes),
          messages_count_(messages_count),
          topics_count_(topics_count),
          topics_(std::move(topics)),
          options_(std::move(options)),
          encryption_key_source_(encryption_key_source),
          encryption_key_fingerprint_(std::move(encryption_key_fingerprint)),
          encryption_kek_fingerprints_(std::move(encryption_kek_fingerprints)),
          shadow_origin_(std::move(shadow_origin)) {}

    static StreamDetails FromFfi(ffi::StreamDetails stream);

    friend class IggyBlockingClient;

    std::uint32_t id_;
    std::uint64_t created_at_;
    std::string name_;
    std::uint64_t size_bytes_;
    std::uint64_t messages_count_;
    std::uint32_t topics_count_;
    std::vector<Topic> topics_;
    ResourceOptions options_;
    std::optional<StreamEncryptionSource> encryption_key_source_;
    std::optional<std::string> encryption_key_fingerprint_;
    std::vector<std::string> encryption_kek_fingerprints_;
    std::optional<std::string> shadow_origin_;
};

/**
 * @brief Snapshot of one stream's metadata and aggregate statistics.
 *
 * GetStreams() returns one of these values for each observed stream.
 *
 * The value describes the stream state observed by the server for one request.
 * It is not a live view. SizeBytes(), MessagesCount(), and TopicsCount() can
 * become stale immediately after the request completes when another client
 * changes the stream.
 *
 * Use GetStream() to retrieve topic summaries for a stream.
 */
class Stream final {
  public:
    /**
     * @brief Returns the numeric ID assigned by the server.
     * @return Numeric stream ID.
     */
    [[nodiscard]] std::uint32_t Id() const noexcept { return id_; }

    /**
     * @brief Returns the server-recorded creation timestamp.
     * @return Timestamp in microseconds.
     */
    [[nodiscard]] std::uint64_t CreatedAt() const noexcept { return created_at_; }

    /**
     * @brief Returns the stream name.
     * @return Name owned by this value.
     */
    [[nodiscard]] const std::string &Name() const noexcept { return name_; }

    /**
     * @brief Returns the aggregate retained stream size.
     * @return Size in bytes.
     */
    [[nodiscard]] std::uint64_t SizeBytes() const noexcept { return size_bytes_; }

    /**
     * @brief Returns the aggregate number of retained stream messages.
     * @return Message count.
     */
    [[nodiscard]] std::uint64_t MessagesCount() const noexcept { return messages_count_; }

    /**
     * @brief Returns the number of topics belonging to the stream.
     * @return Topic count.
     */
    [[nodiscard]] std::uint32_t TopicsCount() const noexcept { return topics_count_; }

    /**
     * @brief Returns stream options and their provenance.
     *
     * Derived() carries the read-only encryption projections. Key material is
     * never returned.
     * @return Options owned by this value.
     */
    [[nodiscard]] const ResourceOptions &Options() const noexcept { return options_; }

    /**
     * @brief Returns who chose the stream's at-rest key.
     * @return Key source. A plaintext stream reports
     *         StreamEncryptionSource::None. `std::nullopt` means the read
     *         carried no source entry or one this SDK build does not know.
     */
    [[nodiscard]] std::optional<StreamEncryptionSource> EncryptionKeySource() const noexcept {
        return encryption_key_source_;
    }

    /**
     * @brief Returns the fingerprint of the stream's key.
     *
     * The value is 16 lowercase hex characters. Compare it with
     * EncryptionKeyFingerprint() of a key you hold to check which key the
     * stream uses.
     * @return Fingerprint, or `std::nullopt` for a plaintext stream.
     */
    [[nodiscard]] const std::optional<std::string> &EncryptionKeyFingerprint() const noexcept {
        return encryption_key_fingerprint_;
    }

    /**
     * @brief Returns the fingerprints of the server keys that wrap the
     *        stream's key.
     * @return One fingerprint outside a server key rotation, empty for a
     *         plaintext stream.
     */
    [[nodiscard]] const std::vector<std::string> &EncryptionKekFingerprints() const noexcept {
        return encryption_kek_fingerprints_;
    }

    /**
     * @brief Returns the geo origin whose topics this shadow stream serves.
     *
     * A shadow stream holds the geo topics of another datacenter and takes no
     * writes: a write to it fails with Kind() shadow_stream_read_only (1021).
     * @return Origin name such as `dc-a`, or `std::nullopt` for any stream
     *         that is not a shadow stream.
     */
    [[nodiscard]] const std::optional<std::string> &ShadowOrigin() const noexcept { return shadow_origin_; }

  private:
    Stream(std::uint32_t id,
           std::uint64_t created_at,
           std::string name,
           std::uint64_t size_bytes,
           std::uint64_t messages_count,
           std::uint32_t topics_count,
           ResourceOptions options,
           std::optional<StreamEncryptionSource> encryption_key_source,
           std::optional<std::string> encryption_key_fingerprint,
           std::vector<std::string> encryption_kek_fingerprints,
           std::optional<std::string> shadow_origin)
        : id_(id),
          created_at_(created_at),
          name_(std::move(name)),
          size_bytes_(size_bytes),
          messages_count_(messages_count),
          topics_count_(topics_count),
          options_(std::move(options)),
          encryption_key_source_(encryption_key_source),
          encryption_key_fingerprint_(std::move(encryption_key_fingerprint)),
          encryption_kek_fingerprints_(std::move(encryption_kek_fingerprints)),
          shadow_origin_(std::move(shadow_origin)) {}

    static Stream FromFfi(ffi::Stream stream);

    friend class IggyBlockingClient;
    friend class StreamsPage;

    std::uint32_t id_;
    std::uint64_t created_at_;
    std::string name_;
    std::uint64_t size_bytes_;
    std::uint64_t messages_count_;
    std::uint32_t topics_count_;
    ResourceOptions options_;
    std::optional<StreamEncryptionSource> encryption_key_source_;
    std::optional<std::string> encryption_key_fingerprint_;
    std::vector<std::string> encryption_kek_fingerprints_;
    std::optional<std::string> shadow_origin_;
};

/**
 * @brief Snapshot of a consumer group member and its partition assignments.
 *
 * ConsumerGroupDetails contains one of these values for every member observed
 * by the server. Membership and partition assignments can change immediately
 * after the request completes.
 */
class ConsumerGroupMember final {
  public:
    /**
     * @brief Returns the numeric ID of the consumer group member.
     * @return Numeric member ID assigned by the server.
     */
    [[nodiscard]] std::uint32_t Id() const noexcept { return id_; }

    /**
     * @brief Returns the server-reported number of partitions assigned to this member.
     * @return Partition count reported by the server.
     */
    [[nodiscard]] std::uint32_t PartitionsCount() const noexcept { return partitions_count_; }

    /**
     * @brief Returns the partitions assigned to this member.
     * @return Partition IDs owned by this value. The reference remains valid
     *         while this ConsumerGroupMember remains alive.
     */
    [[nodiscard]] const std::vector<std::uint32_t> &Partitions() const noexcept { return partitions_; }

  private:
    ConsumerGroupMember(std::uint32_t id, std::uint32_t partitions_count, std::vector<std::uint32_t> partitions)
        : id_(id), partitions_count_(partitions_count), partitions_(std::move(partitions)) {}

    static ConsumerGroupMember FromFfi(ffi::ConsumerGroupMember member);

    friend class ConsumerGroupDetails;

    std::uint32_t id_;
    std::uint32_t partitions_count_;
    std::vector<std::uint32_t> partitions_;
};

/**
 * @brief Snapshot of consumer group metadata.
 *
 * GetConsumerGroups() returns one summary for each consumer group observed in
 * a topic. Use GetConsumerGroup() when individual member and partition
 * assignment details are needed.
 */
class ConsumerGroup final {
  public:
    /**
     * @brief Returns the numeric ID assigned to the consumer group.
     * @return Numeric consumer group ID.
     */
    [[nodiscard]] std::uint32_t Id() const noexcept { return id_; }

    /**
     * @brief Returns the consumer group name.
     * @return Name owned by this value.
     */
    [[nodiscard]] const std::string &Name() const noexcept { return name_; }

    /**
     * @brief Returns the number of partitions consumed by the group.
     * @return Partition count observed by the server for this request.
     */
    [[nodiscard]] std::uint32_t PartitionsCount() const noexcept { return partitions_count_; }

    /**
     * @brief Returns the number of members in the group.
     * @return Member count observed by the server for this request.
     */
    [[nodiscard]] std::uint32_t MembersCount() const noexcept { return members_count_; }

  private:
    ConsumerGroup(std::uint32_t id, std::string name, std::uint32_t partitions_count, std::uint32_t members_count)
        : id_(id), name_(std::move(name)), partitions_count_(partitions_count), members_count_(members_count) {}

    static ConsumerGroup FromFfi(ffi::ConsumerGroup group);

    friend class IggyBlockingClient;
    friend class ConsumerGroupsPage;

    std::uint32_t id_;
    std::string name_;
    std::uint32_t partitions_count_;
    std::uint32_t members_count_;
};

/**
 * @brief Snapshot of consumer group metadata and member details.
 *
 * CreateConsumerGroup() and GetConsumerGroup() return this value. Membership
 * and partition assignments can change immediately after the request
 * completes.
 */
class ConsumerGroupDetails final {
  public:
    /**
     * @brief Returns the numeric ID assigned to the consumer group.
     * @return Numeric consumer group ID.
     */
    [[nodiscard]] std::uint32_t Id() const noexcept { return id_; }

    /**
     * @brief Returns the consumer group name.
     * @return Name owned by this value.
     */
    [[nodiscard]] const std::string &Name() const noexcept { return name_; }

    /**
     * @brief Returns the number of partitions consumed by the group.
     * @return Partition count observed by the server for this request.
     */
    [[nodiscard]] std::uint32_t PartitionsCount() const noexcept { return partitions_count_; }

    /**
     * @brief Returns the server-reported number of members in the group.
     * @return Member count reported by the server.
     */
    [[nodiscard]] std::uint32_t MembersCount() const noexcept { return members_count_; }

    /**
     * @brief Returns the consumer group members and their partition assignments.
     * @return Member details owned by this value. The reference remains valid
     *         while this ConsumerGroupDetails remains alive.
     */
    [[nodiscard]] const std::vector<ConsumerGroupMember> &Members() const noexcept { return members_; }

  private:
    ConsumerGroupDetails(std::uint32_t id,
                         std::string name,
                         std::uint32_t partitions_count,
                         std::uint32_t members_count,
                         std::vector<ConsumerGroupMember> members)
        : id_(id),
          name_(std::move(name)),
          partitions_count_(partitions_count),
          members_count_(members_count),
          members_(std::move(members)) {}

    static ConsumerGroupDetails FromFfi(ffi::ConsumerGroupDetails group);

    friend class IggyBlockingClient;

    std::uint32_t id_;
    std::string name_;
    std::uint32_t partitions_count_;
    std::uint32_t members_count_;
    std::vector<ConsumerGroupMember> members_;
};

/**
 * @brief Identifies one consumer-group membership of a connected client.
 *
 * ClientInfoDetails returns these numeric identifiers for each membership
 * observed by the server. The membership can change immediately after the
 * client information is retrieved.
 */
class ConsumerGroupInfo final {
  public:
    /**
     * @brief Returns the numeric ID of the member group's stream.
     * @return Numeric stream ID.
     */
    [[nodiscard]] std::uint32_t StreamId() const noexcept { return stream_id_; }

    /**
     * @brief Returns the numeric ID of the member group's topic.
     * @return Numeric topic ID.
     */
    [[nodiscard]] std::uint32_t TopicId() const noexcept { return topic_id_; }

    /**
     * @brief Returns the numeric consumer group ID.
     * @return Numeric consumer group ID.
     */
    [[nodiscard]] std::uint32_t GroupId() const noexcept { return group_id_; }

  private:
    ConsumerGroupInfo(std::uint32_t stream_id, std::uint32_t topic_id, std::uint32_t group_id)
        : stream_id_(stream_id), topic_id_(topic_id), group_id_(group_id) {}

    static ConsumerGroupInfo FromFfi(ffi::ConsumerGroupInfo info);

    friend class ClientInfoDetails;

    std::uint32_t stream_id_;
    std::uint32_t topic_id_;
    std::uint32_t group_id_;
};

/**
 * @brief Snapshot summary of a client connection known to the server.
 *
 * GetClients() returns one summary for each connection observed by the server.
 * A client is a transport connection, not an Iggy user. Connections can close,
 * authenticate, or change consumer-group membership immediately after the
 * request completes.
 */
class ClientInfo final {
  public:
    /**
     * @brief Returns the server-assigned connection ID.
     * @return Numeric client ID accepted by GetClient() while the connection
     *         remains known to the server.
     */
    [[nodiscard]] std::uint32_t ClientId() const noexcept { return client_id_; }

    /**
     * @brief Returns the authenticated user ID for this connection.
     * @return Empty when the client has not authenticated.
     */
    [[nodiscard]] const std::optional<std::uint32_t> &UserId() const noexcept { return user_id_; }

    /**
     * @brief Returns the remote address reported by the server.
     * @return Address owned by this value.
     */
    [[nodiscard]] const std::string &Address() const noexcept { return address_; }

    /**
     * @brief Returns the transport name reported by the server.
     * @return Transport name owned by this value.
     */
    [[nodiscard]] const std::string &Transport() const noexcept { return transport_; }

    /**
     * @brief Returns the number of consumer groups joined by this client.
     * @return Membership count observed for this request.
     */
    [[nodiscard]] std::uint32_t ConsumerGroupsCount() const noexcept { return consumer_groups_count_; }

  private:
    ClientInfo(std::uint32_t client_id,
               std::optional<std::uint32_t> user_id,
               std::string address,
               std::string transport,
               std::uint32_t consumer_groups_count)
        : client_id_(client_id),
          user_id_(user_id),
          address_(std::move(address)),
          transport_(std::move(transport)),
          consumer_groups_count_(consumer_groups_count) {}

    static ClientInfo FromFfi(ffi::ClientInfo info);

    friend class IggyBlockingClient;

    std::uint32_t client_id_;
    std::optional<std::uint32_t> user_id_;
    std::string address_;
    std::string transport_;
    std::uint32_t consumer_groups_count_;
};

/**
 * @brief Snapshot of a client connection and its consumer-group memberships.
 *
 * GetMe() and GetClient() return this detailed form. The connection state and
 * memberships are not live and can change immediately after retrieval.
 */
class ClientInfoDetails final {
  public:
    /**
     * @brief Returns the server-assigned connection ID.
     * @return Numeric client ID.
     */
    [[nodiscard]] std::uint32_t ClientId() const noexcept { return client_id_; }

    /**
     * @brief Returns the authenticated user ID for this connection.
     * @return Empty when the client has not authenticated.
     */
    [[nodiscard]] const std::optional<std::uint32_t> &UserId() const noexcept { return user_id_; }

    /**
     * @brief Returns the remote address reported by the server.
     * @return Address owned by this value.
     */
    [[nodiscard]] const std::string &Address() const noexcept { return address_; }

    /**
     * @brief Returns the transport name reported by the server.
     * @return Transport name owned by this value.
     */
    [[nodiscard]] const std::string &Transport() const noexcept { return transport_; }

    /**
     * @brief Returns the server-reported consumer-group membership count.
     * @return Membership count observed for this request.
     */
    [[nodiscard]] std::uint32_t ConsumerGroupsCount() const noexcept { return consumer_groups_count_; }

    /**
     * @brief Returns the observed consumer-group memberships.
     * @return Membership identifiers owned by this value.
     */
    [[nodiscard]] const std::vector<ConsumerGroupInfo> &ConsumerGroups() const noexcept { return consumer_groups_; }

  private:
    ClientInfoDetails(std::uint32_t client_id,
                      std::optional<std::uint32_t> user_id,
                      std::string address,
                      std::string transport,
                      std::uint32_t consumer_groups_count,
                      std::vector<ConsumerGroupInfo> consumer_groups)
        : client_id_(client_id),
          user_id_(user_id),
          address_(std::move(address)),
          transport_(std::move(transport)),
          consumer_groups_count_(consumer_groups_count),
          consumer_groups_(std::move(consumer_groups)) {}

    static ClientInfoDetails FromFfi(ffi::ClientInfoDetails info);

    friend class IggyBlockingClient;

    std::uint32_t client_id_;
    std::optional<std::uint32_t> user_id_;
    std::string address_;
    std::string transport_;
    std::uint32_t consumer_groups_count_;
    std::vector<ConsumerGroupInfo> consumer_groups_;
};

/**
 * @brief Cache counters for one stream, topic, and partition.
 *
 * Stats::CacheMetrics() contains these entries when partition cache metrics
 * are available. The server returns an empty cache-metrics collection.
 */
class CacheMetricEntry final {
  public:
    /**
     * @brief Returns the numeric stream ID for this cache entry.
     * @return Numeric stream ID.
     */
    [[nodiscard]] std::uint32_t StreamId() const noexcept { return stream_id_; }

    /**
     * @brief Returns the numeric topic ID for this cache entry.
     * @return Numeric topic ID.
     */
    [[nodiscard]] std::uint32_t TopicId() const noexcept { return topic_id_; }

    /**
     * @brief Returns the numeric partition ID for this cache entry.
     * @return Numeric partition ID.
     */
    [[nodiscard]] std::uint32_t PartitionId() const noexcept { return partition_id_; }

    /**
     * @brief Returns the cumulative number of cache hits reported by the server.
     * @return Cache hit count.
     */
    [[nodiscard]] std::uint64_t Hits() const noexcept { return hits_; }

    /**
     * @brief Returns the cumulative number of cache misses reported by the server.
     * @return Cache miss count.
     */
    [[nodiscard]] std::uint64_t Misses() const noexcept { return misses_; }

    /**
     * @brief Returns the server-reported ratio of hits to total cache lookups.
     * @return Cache hit ratio.
     */
    [[nodiscard]] float HitRatio() const noexcept { return hit_ratio_; }

  private:
    CacheMetricEntry(std::uint32_t stream_id,
                     std::uint32_t topic_id,
                     std::uint32_t partition_id,
                     std::uint64_t hits,
                     std::uint64_t misses,
                     float hit_ratio)
        : stream_id_(stream_id),
          topic_id_(topic_id),
          partition_id_(partition_id),
          hits_(hits),
          misses_(misses),
          hit_ratio_(hit_ratio) {}

    static CacheMetricEntry FromFfi(ffi::CacheMetricEntry entry);

    friend class Stats;

    std::uint32_t stream_id_;
    std::uint32_t topic_id_;
    std::uint32_t partition_id_;
    std::uint64_t hits_;
    std::uint64_t misses_;
    float hit_ratio_;
};

/**
 * @brief Snapshot of server process, storage, and resource statistics.
 *
 * GetStats() returns process and host measurements from the serving server,
 * together with metadata totals observed for one request. Values are not a
 * live or transactional view. CPU measurements depend on the server's sampling
 * history, and the first sample on a serving thread can report zero. Memory
 * totals honor an effective cgroup limit when one applies. Disk-space values
 * describe the volume containing the configured data directory and can be zero
 * when the server cannot probe that volume.
 */
class Stats final {
  public:
    /**
     * @brief Returns the operating-system process ID of the server.
     * @return Numeric process ID.
     */
    [[nodiscard]] std::uint32_t ProcessId() const noexcept { return process_id_; }

    /**
     * @brief Returns the server process CPU usage.
     * @return Process CPU usage as a percentage.
     */
    [[nodiscard]] float CpuUsage() const noexcept { return cpu_usage_; }

    /**
     * @brief Returns total CPU usage for the available CPU set.
     * @return Total CPU usage as a percentage.
     */
    [[nodiscard]] float TotalCpuUsage() const noexcept { return total_cpu_usage_; }

    /**
     * @brief Returns server process memory usage.
     * @return Process memory usage in bytes.
     */
    [[nodiscard]] std::uint64_t MemoryUsage() const noexcept { return memory_usage_; }

    /**
     * @brief Returns total host or effective cgroup memory.
     * @return Total memory in bytes.
     */
    [[nodiscard]] std::uint64_t TotalMemory() const noexcept { return total_memory_; }

    /**
     * @brief Returns available host or effective cgroup memory.
     * @return Available memory in bytes.
     */
    [[nodiscard]] std::uint64_t AvailableMemory() const noexcept { return available_memory_; }

    /**
     * @brief Returns server process uptime.
     * @return Process uptime in microseconds.
     */
    [[nodiscard]] std::uint64_t RunTimeMicros() const noexcept { return run_time_micros_; }

    /**
     * @brief Returns the server process start time.
     * @return Timestamp in microseconds since the Unix epoch.
     */
    [[nodiscard]] std::uint64_t StartTimeEpochMicros() const noexcept { return start_time_epoch_micros_; }

    /**
     * @brief Returns the server process read-byte count.
     * @return Number of bytes read by the process.
     */
    [[nodiscard]] std::uint64_t ReadBytes() const noexcept { return read_bytes_; }

    /**
     * @brief Returns the server process written-byte count.
     * @return Number of bytes written by the process.
     */
    [[nodiscard]] std::uint64_t WrittenBytes() const noexcept { return written_bytes_; }

    /**
     * @brief Returns the aggregate retained message size.
     * @return Retained message size in bytes.
     */
    [[nodiscard]] std::uint64_t MessagesSizeBytes() const noexcept { return messages_size_bytes_; }

    /**
     * @brief Returns the observed number of streams.
     * @return Stream count.
     */
    [[nodiscard]] std::uint32_t StreamsCount() const noexcept { return streams_count_; }

    /**
     * @brief Returns the observed number of topics.
     * @return Topic count.
     */
    [[nodiscard]] std::uint32_t TopicsCount() const noexcept { return topics_count_; }

    /**
     * @brief Returns the observed number of partitions.
     * @return Partition count.
     */
    [[nodiscard]] std::uint32_t PartitionsCount() const noexcept { return partitions_count_; }

    /**
     * @brief Returns the observed number of partition segments.
     * @return Segment count.
     */
    [[nodiscard]] std::uint32_t SegmentsCount() const noexcept { return segments_count_; }

    /**
     * @brief Returns the observed number of retained messages.
     * @return Message count.
     */
    [[nodiscard]] std::uint64_t MessagesCount() const noexcept { return messages_count_; }

    /**
     * @brief Returns the number of client connections observed by the server.
     * @return Client connection count.
     */
    [[nodiscard]] std::uint32_t ClientsCount() const noexcept { return clients_count_; }

    /**
     * @brief Returns the observed number of consumer groups.
     * @return Consumer group count.
     */
    [[nodiscard]] std::uint32_t ConsumerGroupsCount() const noexcept { return consumer_groups_count_; }

    /**
     * @brief Returns the server host name.
     * @return Host name owned by this value.
     */
    [[nodiscard]] const std::string &Hostname() const noexcept { return hostname_; }

    /**
     * @brief Returns the server operating-system name.
     * @return Operating-system name owned by this value.
     */
    [[nodiscard]] const std::string &OsName() const noexcept { return os_name_; }

    /**
     * @brief Returns the server operating-system version.
     * @return Operating-system version owned by this value.
     */
    [[nodiscard]] const std::string &OsVersion() const noexcept { return os_version_; }

    /**
     * @brief Returns the server kernel version.
     * @return Kernel version owned by this value.
     */
    [[nodiscard]] const std::string &KernelVersion() const noexcept { return kernel_version_; }

    /**
     * @brief Returns the human-readable Iggy server version.
     * @return Version string owned by this value.
     */
    [[nodiscard]] const std::string &IggyServerVersion() const noexcept { return iggy_server_version_; }

    /**
     * @brief Returns the numeric semantic version when reported by the server.
     * @return `major * 1,000,000 + minor * 1,000 + patch`, or `std::nullopt`
     *         when the server does not report a numeric version.
     */
    [[nodiscard]] const std::optional<std::uint32_t> &ServerSemver() const noexcept { return server_semver_; }

    /**
     * @brief Returns partition cache metrics reported by the server.
     * @return Entries owned by this value. The server returns an empty
     *         collection.
     */
    [[nodiscard]] const std::vector<CacheMetricEntry> &CacheMetrics() const noexcept { return cache_metrics_; }

    /**
     * @brief Returns the number of threads in the server process.
     * @return Process thread count.
     */
    [[nodiscard]] std::uint32_t ThreadsCount() const noexcept { return threads_count_; }

    /**
     * @brief Returns free space on the server data-directory volume.
     * @return Free space in bytes, or zero when the probe is unavailable.
     */
    [[nodiscard]] std::uint64_t FreeDiskSpace() const noexcept { return free_disk_space_; }

    /**
     * @brief Returns total space on the server data-directory volume.
     * @return Total space in bytes, or zero when the probe is unavailable.
     */
    [[nodiscard]] std::uint64_t TotalDiskSpace() const noexcept { return total_disk_space_; }

    /**
     * @brief Returns the number of file descriptors the server process holds open.
     * @return Open descriptor count, or zero when the server cannot count them.
     */
    [[nodiscard]] std::uint64_t OpenFilesCount() const noexcept { return open_files_count_; }

    /**
     * @brief Returns the server's soft `RLIMIT_NOFILE`, the count at which opens fail.
     * @return Descriptor limit, or zero when the server cannot read it.
     */
    [[nodiscard]] std::uint64_t OpenFilesLimit() const noexcept { return open_files_limit_; }

  private:
    Stats(std::uint32_t process_id,
          float cpu_usage,
          float total_cpu_usage,
          std::uint64_t memory_usage,
          std::uint64_t total_memory,
          std::uint64_t available_memory,
          std::uint64_t run_time_micros,
          std::uint64_t start_time_epoch_micros,
          std::uint64_t read_bytes,
          std::uint64_t written_bytes,
          std::uint64_t messages_size_bytes,
          std::uint32_t streams_count,
          std::uint32_t topics_count,
          std::uint32_t partitions_count,
          std::uint32_t segments_count,
          std::uint64_t messages_count,
          std::uint32_t clients_count,
          std::uint32_t consumer_groups_count,
          std::string hostname,
          std::string os_name,
          std::string os_version,
          std::string kernel_version,
          std::string iggy_server_version,
          std::optional<std::uint32_t> server_semver,
          std::vector<CacheMetricEntry> cache_metrics,
          std::uint32_t threads_count,
          std::uint64_t free_disk_space,
          std::uint64_t total_disk_space,
          std::uint64_t open_files_count,
          std::uint64_t open_files_limit)
        : process_id_(process_id),
          cpu_usage_(cpu_usage),
          total_cpu_usage_(total_cpu_usage),
          memory_usage_(memory_usage),
          total_memory_(total_memory),
          available_memory_(available_memory),
          run_time_micros_(run_time_micros),
          start_time_epoch_micros_(start_time_epoch_micros),
          read_bytes_(read_bytes),
          written_bytes_(written_bytes),
          messages_size_bytes_(messages_size_bytes),
          streams_count_(streams_count),
          topics_count_(topics_count),
          partitions_count_(partitions_count),
          segments_count_(segments_count),
          messages_count_(messages_count),
          clients_count_(clients_count),
          consumer_groups_count_(consumer_groups_count),
          hostname_(std::move(hostname)),
          os_name_(std::move(os_name)),
          os_version_(std::move(os_version)),
          kernel_version_(std::move(kernel_version)),
          iggy_server_version_(std::move(iggy_server_version)),
          server_semver_(server_semver),
          cache_metrics_(std::move(cache_metrics)),
          threads_count_(threads_count),
          free_disk_space_(free_disk_space),
          total_disk_space_(total_disk_space),
          open_files_count_(open_files_count),
          open_files_limit_(open_files_limit) {}

    static Stats FromFfi(ffi::Stats stats);

    friend class IggyBlockingClient;

    std::uint32_t process_id_;
    float cpu_usage_;
    float total_cpu_usage_;
    std::uint64_t memory_usage_;
    std::uint64_t total_memory_;
    std::uint64_t available_memory_;
    std::uint64_t run_time_micros_;
    std::uint64_t start_time_epoch_micros_;
    std::uint64_t read_bytes_;
    std::uint64_t written_bytes_;
    std::uint64_t messages_size_bytes_;
    std::uint32_t streams_count_;
    std::uint32_t topics_count_;
    std::uint32_t partitions_count_;
    std::uint32_t segments_count_;
    std::uint64_t messages_count_;
    std::uint32_t clients_count_;
    std::uint32_t consumer_groups_count_;
    std::string hostname_;
    std::string os_name_;
    std::string os_version_;
    std::string kernel_version_;
    std::string iggy_server_version_;
    std::optional<std::uint32_t> server_semver_;
    std::vector<CacheMetricEntry> cache_metrics_;
    std::uint32_t threads_count_;
    std::uint64_t free_disk_space_;
    std::uint64_t total_disk_space_;
    std::uint64_t open_files_count_;
    std::uint64_t open_files_limit_;
};

/**
 * @brief Compression algorithm used for topic messages.
 *
 * Selects whether messages in a topic are stored as-is or compressed with
 * gzip.
 *
 * @note The value is passed across the Rust FFI as a string. The Rust client
 *       rejects unsupported values.
 */
class CompressionAlgorithm final : private detail::StringTag<CompressionAlgorithm> {
  public:
    /** @brief Returns the uncompressed storage option. */
    static CompressionAlgorithm None() { return CompressionAlgorithm("none"); }

    /** @brief Returns the gzip compression option. */
    static CompressionAlgorithm Gzip() { return CompressionAlgorithm("gzip"); }

    /**
     * @brief Returns the compression algorithm name.
     * @return Compression algorithm name.
     */
    [[nodiscard]] std::string_view Value() const { return detail::StringTag<CompressionAlgorithm>::Value(); }

  private:
    explicit CompressionAlgorithm(std::string algorithm)
        : detail::StringTag<CompressionAlgorithm>(std::move(algorithm)) {}
};

/**
 * @brief Compression algorithm used for system snapshot archives.
 *
 * Selects how snapshot data is compressed in the generated archive.
 *
 * @note The value is passed across the Rust FFI as a string. The Rust client
 *       rejects unsupported values.
 */
class SnapshotCompression final : private detail::StringTag<SnapshotCompression> {
  public:
    /** @brief Returns the uncompressed storage option. */
    static SnapshotCompression Stored() { return SnapshotCompression("stored"); }

    /** @brief Returns the Deflate compression option. */
    static SnapshotCompression Deflated() { return SnapshotCompression("deflated"); }

    /** @brief Uses bzip2 for better compression with slower processing. */
    static SnapshotCompression Bzip2() { return SnapshotCompression("bzip2"); }

    /** @brief Uses Zstandard for fast compression and decompression. */
    static SnapshotCompression Zstd() { return SnapshotCompression("zstd"); }

    /** @brief Uses LZMA for high compression, especially for larger files. */
    static SnapshotCompression Lzma() { return SnapshotCompression("lzma"); }

    /** @brief Uses XZ for LZMA-like compression with faster decompression. */
    static SnapshotCompression Xz() { return SnapshotCompression("xz"); }

    /**
     * @brief Returns the snapshot compression algorithm name.
     * @return Snapshot compression algorithm name.
     */
    [[nodiscard]] std::string_view Value() const { return detail::StringTag<SnapshotCompression>::Value(); }

  private:
    explicit SnapshotCompression(std::string snapshot_compression)
        : detail::StringTag<SnapshotCompression>(std::move(snapshot_compression)) {}
};

/**
 * @brief Selects data to include in a system snapshot.
 */
class SystemSnapshotType final : private detail::StringTag<SystemSnapshotType> {
  public:
    /** @brief Includes an overview of the file-system structure. */
    static SystemSnapshotType FilesystemOverview() { return SystemSnapshotType("filesystem_overview"); }

    /** @brief Includes currently running processes. */
    static SystemSnapshotType ProcessList() { return SystemSnapshotType("process_list"); }

    /** @brief Includes CPU, memory, and other resource usage statistics. */
    static SystemSnapshotType ResourceUsage() { return SystemSnapshotType("resource_usage"); }

    /** @brief Includes the test snapshot used for development and testing. */
    static SystemSnapshotType Test() { return SystemSnapshotType("test"); }

    /** @brief Includes server logs from the configured logging directory. */
    static SystemSnapshotType ServerLogs() { return SystemSnapshotType("server_logs"); }

    /** @brief Includes server configuration. */
    static SystemSnapshotType ServerConfig() { return SystemSnapshotType("server_config"); }

    /** @brief Includes all available snapshot data. */
    static SystemSnapshotType All() { return SystemSnapshotType("all"); }

    /**
     * @brief Returns the value passed to the client implementation.
     * @return System snapshot type name.
     */
    [[nodiscard]] std::string_view SnapshotTypeValue() const { return Value(); }

  private:
    explicit SystemSnapshotType(std::string snapshot_type)
        : detail::StringTag<SystemSnapshotType>(std::move(snapshot_type)) {}
};

/**
 * @brief Maximum retained size of a topic.
 *
 * A topic may use the server default, have no size limit, or use an explicit
 * byte limit.
 *
 * Use ServerDefault(), Unlimited(), or FromBytes() to select the retention
 * limit.
 */
class MaxTopicSize final : private detail::StringTag<MaxTopicSize> {
  public:
    /** @brief Returns the server-default size option. */
    static MaxTopicSize ServerDefault() { return MaxTopicSize("server_default"); }

    /** @brief Returns the unlimited size option. */
    static MaxTopicSize Unlimited() { return MaxTopicSize("unlimited"); }

    /**
     * @brief Creates an explicit topic size limit.
     * @param bytes Maximum topic size in bytes.
     * @return Server-default size for zero, unlimited size for
     *         std::numeric_limits<std::uint64_t>::max(), or the requested limit.
     * @note The configured limit cannot be smaller than the topic's effective segment size.
     */
    static MaxTopicSize FromBytes(std::uint64_t bytes) {
        if (bytes == 0) {
            return ServerDefault();
        }
        if (bytes == std::numeric_limits<std::uint64_t>::max()) {
            return Unlimited();
        }
        return MaxTopicSize(std::to_string(bytes));
    }

    /**
     * @brief Returns the value passed to the client implementation.
     * @return Topic size option or decimal byte count.
     */
    [[nodiscard]] std::string_view Value() const { return detail::StringTag<MaxTopicSize>::Value(); }

  private:
    explicit MaxTopicSize(std::string max_topic_size) : detail::StringTag<MaxTopicSize>(std::move(max_topic_size)) {}
};

/**
 * @brief Message retention policy for a topic.
 *
 * Use ServerDefault(), NeverExpire(), or Duration() to select the retention
 * policy.
 */
class Expiry final {
  public:
    /** @brief Returns the server-default expiry policy. */
    static Expiry ServerDefault() { return Expiry("server_default", 0); }

    /**
     * @brief Keeps messages until another operation removes them, such as
     *        topic deletion.
     */
    static Expiry NeverExpire() { return Expiry("never_expire", std::numeric_limits<std::uint64_t>::max()); }

    /**
     * @brief Creates a time-based expiry policy.
     * @param micros Message lifetime in microseconds.
     * @return Time-based expiry policy.
     * @throws std::invalid_argument if @p micros is zero.
     */
    static Expiry Duration(std::uint64_t micros) {
        if (micros == 0) {
            throw std::invalid_argument("Expiry duration must be greater than zero");
        }
        return Expiry("duration", micros);
    }

    /**
     * @brief Returns the expiry policy kind.
     * @return One of server_default, never_expire, or duration.
     */
    [[nodiscard]] std::string_view Kind() const { return expiry_kind_; }

    /**
     * @brief Returns the value associated with the expiry policy.
     * @return Duration in microseconds for Duration(), zero for ServerDefault(),
     *         or std::numeric_limits<std::uint64_t>::max() for NeverExpire().
     */
    [[nodiscard]] std::uint64_t Value() const { return expiry_value_; }

  private:
    explicit Expiry(std::string expiry_kind, std::uint64_t expiry_value)
        : expiry_kind_(std::move(expiry_kind)), expiry_value_(expiry_value) {}

    std::string expiry_kind_;
    std::uint64_t expiry_value_;
};

/**
 * @brief Storage guarantee required before an operation reports completion.
 *
 * Both policies persist data through the replicated journal. Replicated waits
 * for quorum commit without an additional stable-storage barrier. Persisted
 * also requires recoverable stable-storage copies on the quorum. Topic message
 * durability and consumer-offset durability are configured independently.
 */
enum class Durability : std::uint8_t {
    Replicated,  ///< Wait for quorum commit.
    Persisted,   ///< Wait for quorum commit backed by stable storage.
};

constexpr std::string_view to_string(const Durability durability) {
    switch (durability) {
        case Durability::Replicated:
            return "replicated";
        case Durability::Persisted:
            return "persisted";
    }
    throw std::invalid_argument("Unknown durability");
}

/**
 * @brief Whether a topic's partition set may change after creation.
 */
enum class PartitionResizePolicy : std::uint8_t {
    Mutable,  ///< Partitions may be created and deleted later.
    Fixed,    ///< The partition set is fixed at topic creation.
};

constexpr std::string_view to_string(const PartitionResizePolicy policy) {
    switch (policy) {
        case PartitionResizePolicy::Mutable:
            return "mutable";
        case PartitionResizePolicy::Fixed:
            return "fixed";
    }
    throw std::invalid_argument("Unknown partition resize policy");
}

/**
 * @brief Option keys of the stream scope, in catalog order.
 *
 * Name is updatable. EncryptionKey is a create-only secret. The fingerprint,
 * source, and shadow origin keys are read-only projections. No stream key is
 * resettable.
 */
enum class StreamOptionKey : std::uint8_t {
    Name,
    EncryptionKey,
    EncryptionKeySource,
    EncryptionKeyFingerprint,
    EncryptionKekFingerprint,
    ShadowOrigin,
};

constexpr std::string_view to_string(const StreamOptionKey key) {
    switch (key) {
        case StreamOptionKey::Name:
            return "name";
        case StreamOptionKey::EncryptionKey:
            return "encryption_key";
        case StreamOptionKey::EncryptionKeySource:
            return "encryption_key_source";
        case StreamOptionKey::EncryptionKeyFingerprint:
            return "encryption_key_fingerprint";
        case StreamOptionKey::EncryptionKekFingerprint:
            return "encryption_kek_fingerprint";
        case StreamOptionKey::ShadowOrigin:
            return "shadow_origin";
    }
    throw std::invalid_argument("Unknown stream option key");
}

/**
 * @brief Option keys of the topic scope, in catalog order.
 *
 * Name, MessageExpiry, MaxTopicSize, LocalRetentionAge, and
 * LocalRetentionSize are updatable, and all of them but Name are also
 * resettable. An update can turn TieredStorage on, never off. GeoMode and the
 * durations from FreshUploadInterval to LongTermRewriteMaxInterval are only
 * on a geo topic, where an update can set them but not reset them. An update
 * can set ReadCacheSize and ReadAhead on any topic but not reset them. Every
 * other key is create-only.
 */
enum class TopicOptionKey : std::uint8_t {
    Name,
    CompressionAlgorithm,
    MessageExpiry,
    MaxTopicSize,
    SegmentSize,
    Durability,
    ConsumerOffsetDurability,
    PartitionResizePolicy,
    MessagesRequiredToSave,
    SizeOfMessagesRequiredToSave,
    PreallocateSegments,
    ReplicationFactor,
    SegmentMaxAge,
    TieredStorage,
    LocalRetentionAge,
    LocalRetentionSize,
    TopicType,
    GeoMode,
    FreshUploadInterval,
    ConsumerOffsetUploadInterval,
    PositionsPublishInterval,
    TombstoneGrace,
    PositionsResumeTimeout,
    LongTermRewriteMaxInterval,
    ReadCacheSize,
    ReadAhead,
};

constexpr std::string_view to_string(const TopicOptionKey key) {
    switch (key) {
        case TopicOptionKey::Name:
            return "name";
        case TopicOptionKey::CompressionAlgorithm:
            return "compression_algorithm";
        case TopicOptionKey::MessageExpiry:
            return "message_expiry";
        case TopicOptionKey::MaxTopicSize:
            return "max_topic_size";
        case TopicOptionKey::SegmentSize:
            return "segment_size";
        case TopicOptionKey::Durability:
            return "durability";
        case TopicOptionKey::ConsumerOffsetDurability:
            return "consumer_offset_durability";
        case TopicOptionKey::PartitionResizePolicy:
            return "partition_resize_policy";
        case TopicOptionKey::MessagesRequiredToSave:
            return "messages_required_to_save";
        case TopicOptionKey::SizeOfMessagesRequiredToSave:
            return "size_of_messages_required_to_save";
        case TopicOptionKey::PreallocateSegments:
            return "preallocate_segments";
        case TopicOptionKey::ReplicationFactor:
            return "replication_factor";
        case TopicOptionKey::SegmentMaxAge:
            return "segment_max_age";
        case TopicOptionKey::TieredStorage:
            return "tiered_storage";
        case TopicOptionKey::LocalRetentionAge:
            return "local_retention_age";
        case TopicOptionKey::LocalRetentionSize:
            return "local_retention_size";
        case TopicOptionKey::TopicType:
            return "topic_type";
        case TopicOptionKey::GeoMode:
            return "geo_mode";
        case TopicOptionKey::FreshUploadInterval:
            return "fresh_upload_interval";
        case TopicOptionKey::ConsumerOffsetUploadInterval:
            return "consumer_offset_upload_interval";
        case TopicOptionKey::PositionsPublishInterval:
            return "positions_publish_interval";
        case TopicOptionKey::TombstoneGrace:
            return "tombstone_grace";
        case TopicOptionKey::PositionsResumeTimeout:
            return "positions_resume_timeout";
        case TopicOptionKey::LongTermRewriteMaxInterval:
            return "long_term_rewrite_max_interval";
        case TopicOptionKey::ReadCacheSize:
            return "read_cache_size";
        case TopicOptionKey::ReadAhead:
            return "read_ahead";
    }
    throw std::invalid_argument("Unknown topic option key");
}

/**
 * @brief Option keys of the user scope, in catalog order.
 *
 * Both keys are updatable. Neither is resettable.
 */
enum class UserOptionKey : std::uint8_t {
    Username,
    Status,
};

constexpr std::string_view to_string(const UserOptionKey key) {
    switch (key) {
        case UserOptionKey::Username:
            return "username";
        case UserOptionKey::Status:
            return "status";
    }
    throw std::invalid_argument("Unknown user option key");
}

/**
 * @brief Options for creating a topic.
 *
 * Use the typed setters to configure supported topic settings. Leave a setting
 * unset to use the server default. Use SetRawEntries() for supported options
 * that do not yet have a typed setter. When both specify the same option, the
 * typed setting takes precedence.
 *
 * The durations from SetFreshUploadInterval() to
 * SetLongTermRewriteMaxInterval() override the server settings of the same
 * name on every node. Only a geo topic takes them: the server refuses one on
 * a normal topic with InvalidOptionValue. Zero is a value, sent as zero, and
 * an unset duration leaves the node to its own setting.
 *
 * SetReadCacheSize() and SetReadAhead() override the `[tiered_storage]`
 * server settings of the same name on every node, on any topic. Zero is a
 * value that turns the setting off for the topic, and an unset one leaves the
 * node to its own setting.
 */
class TopicCreateOptions final {
  public:
    TopicCreateOptions() = default;

    /**
     * @brief Returns the number of partitions to create.
     * @return Configured partition count, or `std::nullopt` to default to 1.
     */
    [[nodiscard]] std::optional<std::uint32_t> PartitionsCount() const noexcept { return partitions_count_; }

    /**
     * @brief Sets the number of partitions to create.
     * @param partitions_count Number of partitions, from 0 to 1,000 inclusive.
     * @return Reference to this options object.
     */
    TopicCreateOptions &SetPartitionsCount(std::uint32_t partitions_count) noexcept {
        partitions_count_ = partitions_count;
        return *this;
    }

    /**
     * @brief Returns the topic storage compression setting.
     * @return Configured compression algorithm, or `std::nullopt` to use the
     *         server default.
     */
    [[nodiscard]] const std::optional<::iggy::CompressionAlgorithm> &CompressionAlgorithm() const noexcept {
        return compression_algorithm_;
    }

    /**
     * @brief Sets the topic storage compression algorithm.
     * @param compression_algorithm Compression algorithm to use.
     * @return Reference to this options object.
     */
    TopicCreateOptions &SetCompressionAlgorithm(::iggy::CompressionAlgorithm compression_algorithm) {
        compression_algorithm_ = std::move(compression_algorithm);
        return *this;
    }

    /**
     * @brief Returns the message retention policy.
     * @return Configured expiry policy, or `std::nullopt` to use the server
     *         default.
     */
    [[nodiscard]] const std::optional<::iggy::Expiry> &MessageExpiry() const noexcept { return message_expiry_; }

    /**
     * @brief Sets the message retention policy.
     * @param message_expiry Expiry policy to apply. Expiry::ServerDefault()
     *        clears an explicitly configured policy.
     * @return Reference to this options object.
     */
    TopicCreateOptions &SetMessageExpiry(::iggy::Expiry message_expiry) {
        if (message_expiry.Kind() == "server_default") {
            message_expiry_.reset();
        } else {
            message_expiry_ = std::move(message_expiry);
        }
        return *this;
    }

    /**
     * @brief Returns the maximum retained topic size.
     * @return Configured size limit, or `std::nullopt` to use the server
     *         default.
     */
    [[nodiscard]] const std::optional<::iggy::MaxTopicSize> &MaxTopicSize() const noexcept { return max_topic_size_; }

    /**
     * @brief Sets the maximum retained topic size.
     * @param max_topic_size Maximum size to retain. The limit cannot be smaller
     *        than the configured segment size.
     * @return Reference to this options object.
     */
    TopicCreateOptions &SetMaxTopicSize(::iggy::MaxTopicSize max_topic_size) {
        if (max_topic_size.Value() == "server_default") {
            max_topic_size_.reset();
        } else {
            max_topic_size_ = std::move(max_topic_size);
        }
        return *this;
    }

    /**
     * @brief Returns the partition segment size.
     * @return Configured segment size in bytes, or `std::nullopt` to use the
     *         server default.
     */
    [[nodiscard]] std::optional<std::uint64_t> SegmentSize() const noexcept { return segment_size_; }

    /**
     * @brief Sets the size at which each partition segment rotates.
     * @param segment_size Segment size in bytes. Specify zero to use the server
     *        default; otherwise it must be a multiple of 512 between 1 MiB and
     *        1 GiB inclusive.
     * @return Reference to this options object.
     */
    TopicCreateOptions &SetSegmentSize(std::uint64_t segment_size) noexcept {
        segment_size_ = segment_size;
        return *this;
    }

    /**
     * @brief Returns the message completion policy.
     * @return Configured policy, or `std::nullopt` to use the server default
     *         (`replicated`).
     */
    [[nodiscard]] std::optional<::iggy::Durability> Durability() const noexcept { return durability_; }

    /**
     * @brief Sets the message completion policy.
     * @param durability `replicated` or `persisted`, independent of the
     *        consumer-offset policy.
     * @return Reference to this options object.
     */
    TopicCreateOptions &SetDurability(::iggy::Durability durability) noexcept {
        durability_ = durability;
        return *this;
    }

    /**
     * @brief Returns the consumer-offset completion policy.
     * @return Configured policy, or `std::nullopt` to use the server default
     *         (`replicated`).
     */
    [[nodiscard]] std::optional<::iggy::Durability> ConsumerOffsetDurability() const noexcept {
        return consumer_offset_durability_;
    }

    /**
     * @brief Sets the consumer-offset completion policy.
     * @param durability `replicated` or `persisted`, independent of the
     *        message policy.
     * @return Reference to this options object.
     */
    TopicCreateOptions &SetConsumerOffsetDurability(::iggy::Durability durability) noexcept {
        consumer_offset_durability_ = durability;
        return *this;
    }

    /**
     * @brief Returns whether the topic's partition set may change later.
     * @return Configured policy, or `std::nullopt` to use the server default
     *         (`mutable`).
     */
    [[nodiscard]] std::optional<::iggy::PartitionResizePolicy> PartitionResizePolicy() const noexcept {
        return partition_resize_policy_;
    }

    /**
     * @brief Sets whether the topic's partition set may change later.
     * @param policy PartitionResizePolicy::Fixed makes the server reject later
     *        partition creation and deletion on this topic.
     * @return Reference to this options object.
     */
    TopicCreateOptions &SetPartitionResizePolicy(::iggy::PartitionResizePolicy policy) noexcept {
        partition_resize_policy_ = policy;
        return *this;
    }

    /**
     * @brief Returns the message-count threshold for flushing the journal.
     * @return Configured threshold, or `std::nullopt` to use the server default.
     */
    [[nodiscard]] std::optional<std::uint32_t> MessagesRequiredToSave() const noexcept {
        return messages_required_to_save_;
    }

    /**
     * @brief Sets the message-count threshold for flushing the journal.
     *
     * The journal is flushed when this or the byte threshold is reached first.
     * @param messages_required_to_save Number of messages, from 1 to 16,777,216
     *        inclusive.
     * @return Reference to this options object.
     */
    TopicCreateOptions &SetMessagesRequiredToSave(std::uint32_t messages_required_to_save) noexcept {
        messages_required_to_save_ = messages_required_to_save;
        return *this;
    }

    /**
     * @brief Returns the byte threshold for flushing the journal.
     * @return Configured threshold in bytes, or `std::nullopt` to use the
     *         server default.
     */
    [[nodiscard]] std::optional<std::uint64_t> SizeOfMessagesRequiredToSave() const noexcept {
        return size_of_messages_required_to_save_;
    }

    /**
     * @brief Sets the byte threshold for flushing the journal.
     *
     * The journal is flushed when this or the message-count threshold is reached
     * first.
     * @param size_of_messages_required_to_save Size in bytes. Specify zero to
     *        use the server default; otherwise it must be between 1 and 1 GiB
     *        inclusive.
     * @return Reference to this options object.
     */
    TopicCreateOptions &SetSizeOfMessagesRequiredToSave(std::uint64_t size_of_messages_required_to_save) noexcept {
        size_of_messages_required_to_save_ = size_of_messages_required_to_save;
        return *this;
    }

    /**
     * @brief Returns whether partition segments are preallocated on disk.
     * @return Configured setting, or `std::nullopt` to use the server default.
     */
    [[nodiscard]] std::optional<bool> PreallocateSegments() const noexcept { return preallocate_segments_; }

    /**
     * @brief Sets whether partition segments are preallocated on disk.
     * @param preallocate_segments `true` to reserve segment space during topic
     *        creation; `false` otherwise.
     * @return Reference to this options object.
     * @note The total preallocated space cannot exceed 64 GiB.
     */
    TopicCreateOptions &SetPreallocateSegments(bool preallocate_segments) noexcept {
        preallocate_segments_ = preallocate_segments;
        return *this;
    }

    /**
     * @brief Returns the number of nodes that store each partition.
     * @return Configured replication factor, or `std::nullopt` to apply the
     *         server's `[cluster] default_replication_factor`: every node
     *         unless an operator set a number.
     */
    [[nodiscard]] std::optional<std::uint32_t> ReplicationFactor() const noexcept { return replication_factor_; }

    /**
     * @brief Sets the number of nodes that store each partition.
     *
     * A write commits on a quorum of these nodes, so 2 keeps two copies but
     * stops accepting writes while either node is down.
     * @param replication_factor Number of nodes, from 1 to 32 inclusive and at
     *        most the cluster's node count.
     * @return Reference to this options object.
     * @note The server rejects an out-of-range value with
     *       InvalidReplicationFactor (2018).
     */
    TopicCreateOptions &SetReplicationFactor(std::uint32_t replication_factor) noexcept {
        replication_factor_ = replication_factor;
        return *this;
    }

    /**
     * @brief Returns the age at which a partition's active segment rolls.
     * @return Configured age, or `std::nullopt` to roll segments by size alone.
     */
    [[nodiscard]] const std::optional<::iggy::Expiry> &SegmentMaxAge() const noexcept { return segment_max_age_; }

    /**
     * @brief Sets the age at which a partition's active segment rolls.
     *
     * A batch stamped this long after the active segment's first batch starts
     * the next segment. A fully idle partition keeps its segment open.
     * @param segment_max_age Age to roll at, at least 10 minutes, or
     *        Expiry::NeverExpire() to roll by size alone.
     *        Expiry::ServerDefault() clears an explicitly configured age.
     * @return Reference to this options object.
     * @note The server refuses a duration together with
     *       SetPreallocateSegments(true).
     */
    TopicCreateOptions &SetSegmentMaxAge(::iggy::Expiry segment_max_age) {
        if (segment_max_age.Kind() == "server_default") {
            segment_max_age_.reset();
        } else {
            segment_max_age_ = std::move(segment_max_age);
        }
        return *this;
    }

    /**
     * @brief Returns whether sealed segments move to the object store.
     * @return Configured setting, or `std::nullopt` to use the server default
     *         (`false`).
     */
    [[nodiscard]] std::optional<bool> TieredStorage() const noexcept { return tiered_storage_; }

    /**
     * @brief Sets whether sealed segments move to the object store.
     * @param tiered_storage `true` to tier the topic; `false` otherwise.
     * @return Reference to this options object.
     * @note The server refuses `true` with FeatureUnavailable until it tiers
     *       topics.
     */
    TopicCreateOptions &SetTieredStorage(bool tiered_storage) noexcept {
        tiered_storage_ = tiered_storage;
        return *this;
    }

    /**
     * @brief Returns how long a tiered topic keeps an uploaded segment on
     *        local disk.
     * @return Configured age, or `std::nullopt` to use the server default
     *         (one day).
     */
    [[nodiscard]] const std::optional<::iggy::Expiry> &LocalRetentionAge() const noexcept {
        return local_retention_age_;
    }

    /**
     * @brief Sets how long a tiered topic keeps an uploaded segment on local
     *        disk.
     * @param local_retention_age Age to keep an uploaded segment on local
     *        disk. Expiry::ServerDefault() clears an explicitly configured
     *        age.
     * @return Reference to this options object.
     * @note The server refuses an age above a finite message expiry.
     */
    TopicCreateOptions &SetLocalRetentionAge(::iggy::Expiry local_retention_age) {
        if (local_retention_age.Kind() == "server_default") {
            local_retention_age_.reset();
        } else {
            local_retention_age_ = std::move(local_retention_age);
        }
        return *this;
    }

    /**
     * @brief Returns the cap on the uploaded segments a tiered topic keeps on
     *        local disk.
     * @return Configured size limit, or `std::nullopt` to use the server
     *         default (unlimited).
     */
    [[nodiscard]] const std::optional<::iggy::MaxTopicSize> &LocalRetentionSize() const noexcept {
        return local_retention_size_;
    }

    /**
     * @brief Sets the cap on the uploaded segments a tiered topic keeps on
     *        local disk.
     * @param local_retention_size Topic-wide size of uploaded segments to
     *        keep on local disk. MaxTopicSize::ServerDefault() clears an
     *        explicitly configured limit.
     * @return Reference to this options object.
     * @note The server refuses a size above a finite maximum topic size.
     */
    TopicCreateOptions &SetLocalRetentionSize(::iggy::MaxTopicSize local_retention_size) {
        if (local_retention_size.Value() == "server_default") {
            local_retention_size_.reset();
        } else {
            local_retention_size_ = std::move(local_retention_size);
        }
        return *this;
    }

    /**
     * @brief Returns what the topic is.
     * @return Configured type, or `std::nullopt` to use the server default
     *         (`normal`).
     */
    [[nodiscard]] std::optional<::iggy::TopicType> TopicType() const noexcept { return topic_type_; }

    /**
     * @brief Sets what the topic is.
     * @param topic_type TopicType::Geo also makes the topic's messages
     *        readable in the other datacenters, through the object store.
     * @return Reference to this options object.
     * @note A geo topic needs an object store on every node of the cluster:
     *       while one is not ready, the server refuses TopicType::Geo with
     *       FeatureUnavailable. A geo topic refuses an encrypted stream, and
     *       tiered storage outside GeoMode::GeoLink, keeps its name and
     *       options, and can add partitions but never delete one.
     */
    TopicCreateOptions &SetTopicType(::iggy::TopicType topic_type) noexcept {
        topic_type_ = topic_type;
        return *this;
    }

    /**
     * @brief Returns how a geo topic writes its messages.
     * @return Configured mode, or `std::nullopt` to use `geo` on a geo topic.
     */
    [[nodiscard]] std::optional<::iggy::GeoMode> GeoMode() const noexcept { return geo_mode_; }

    /**
     * @brief Sets how a geo topic writes its messages.
     * @param geo_mode GeoMode::Geo uploads a batch to the object store before
     *        it commits. GeoMode::GeoTiered replicates it first and uploads
     *        sealed segments later. GeoMode::GeoLink replicates it first, and
     *        the other datacenters pull the messages over a link between the
     *        clusters.
     * @return Reference to this options object.
     * @note GeoMode::GeoLink needs a `[geo] origin` on the cluster, and alone
     *       takes tiered storage. Every mode fixes both durability policies
     *       to Durability::Persisted. A topic update switches a geo topic
     *       between GeoMode::Geo and GeoMode::GeoTiered. The server refuses
     *       any mode on a normal topic.
     */
    TopicCreateOptions &SetGeoMode(::iggy::GeoMode geo_mode) noexcept {
        geo_mode_ = geo_mode;
        return *this;
    }

    /**
     * @brief Returns the longest time a send to the geo topic waits for the
     *        upload of its fresh object to start.
     * @return Configured duration, or `std::nullopt` to apply each node's
     *         `[tiered_storage] fresh_upload_interval`.
     */
    [[nodiscard]] std::optional<std::chrono::microseconds> FreshUploadInterval() const noexcept {
        return geo_durations_.fresh_upload_interval;
    }

    /**
     * @brief Sets the longest time a send to the geo topic waits for the
     *        upload of its fresh object to start.
     *
     * One object carries the sends of every partition a shard leads, so a
     * send also goes with an earlier upload.
     * @param fresh_upload_interval Duration from zero to 10 s.
     * @return Reference to this options object.
     * @throws std::invalid_argument if @p fresh_upload_interval is negative.
     */
    TopicCreateOptions &SetFreshUploadInterval(std::chrono::microseconds fresh_upload_interval) {
        geo_durations_.fresh_upload_interval = detail::GeoTopicDuration(fresh_upload_interval);
        return *this;
    }

    /**
     * @brief Returns the shortest time between two uploads of the positions
     *        that the offset stores of the geo topic's consumer groups wait
     *        for.
     * @return Configured duration, or `std::nullopt` to apply each node's
     *         `[geo] consumer_offset_upload_interval`.
     */
    [[nodiscard]] std::optional<std::chrono::microseconds> ConsumerOffsetUploadInterval() const noexcept {
        return geo_durations_.consumer_offset_upload_interval;
    }

    /**
     * @brief Sets the shortest time between two uploads of the positions that
     *        the offset stores of the geo topic's consumer groups wait for.
     * @param consumer_offset_upload_interval Duration from zero to 1 s. Zero
     *        answers such a store at its local commit.
     * @return Reference to this options object.
     * @throws std::invalid_argument if @p consumer_offset_upload_interval is
     *         negative.
     */
    TopicCreateOptions &SetConsumerOffsetUploadInterval(std::chrono::microseconds consumer_offset_upload_interval) {
        geo_durations_.consumer_offset_upload_interval = detail::GeoTopicDuration(consumer_offset_upload_interval);
        return *this;
    }

    /**
     * @brief Returns how often a node uploads the changed positions of the
     *        geo topic's consumer groups.
     * @return Configured duration, or `std::nullopt` to apply each node's
     *         `[geo] positions_publish_interval`.
     */
    [[nodiscard]] std::optional<std::chrono::microseconds> PositionsPublishInterval() const noexcept {
        return geo_durations_.positions_publish_interval;
    }

    /**
     * @brief Sets how often a node uploads the changed positions of the geo
     *        topic's consumer groups.
     * @param positions_publish_interval Duration longer than zero.
     * @return Reference to this options object.
     * @throws std::invalid_argument if @p positions_publish_interval is
     *         negative.
     */
    TopicCreateOptions &SetPositionsPublishInterval(std::chrono::microseconds positions_publish_interval) {
        geo_durations_.positions_publish_interval = detail::GeoTopicDuration(positions_publish_interval);
        return *this;
    }

    /**
     * @brief Returns how long the tombstone and the objects of the geo topic
     *        stay in the object store after it is deleted.
     * @return Configured duration, or `std::nullopt` to apply each node's
     *         `[geo] tombstone_grace`.
     */
    [[nodiscard]] std::optional<std::chrono::microseconds> TombstoneGrace() const noexcept {
        return geo_durations_.tombstone_grace;
    }

    /**
     * @brief Sets how long the tombstone and the objects of the geo topic stay
     *        in the object store after it is deleted.
     * @param tombstone_grace Duration longer than zero.
     * @return Reference to this options object.
     * @throws std::invalid_argument if @p tombstone_grace is negative.
     */
    TopicCreateOptions &SetTombstoneGrace(std::chrono::microseconds tombstone_grace) {
        geo_durations_.tombstone_grace = detail::GeoTopicDuration(tombstone_grace);
        return *this;
    }

    /**
     * @brief Returns how long, after a node starts, the group polls of the geo
     *        topic wait for the positions of the geo peers.
     * @return Configured duration, or `std::nullopt` to apply each node's
     *         `[geo] positions_resume_timeout`.
     */
    [[nodiscard]] std::optional<std::chrono::microseconds> PositionsResumeTimeout() const noexcept {
        return geo_durations_.positions_resume_timeout;
    }

    /**
     * @brief Sets how long, after a node starts, the group polls of the geo
     *        topic wait for the positions of the geo peers.
     * @param positions_resume_timeout Duration to wait. Zero does not wait.
     * @return Reference to this options object.
     * @throws std::invalid_argument if @p positions_resume_timeout is negative.
     */
    TopicCreateOptions &SetPositionsResumeTimeout(std::chrono::microseconds positions_resume_timeout) {
        geo_durations_.positions_resume_timeout = detail::GeoTopicDuration(positions_resume_timeout);
        return *this;
    }

    /**
     * @brief Returns the longest wait between two long-term rewrites of a
     *        partition of the geo topic.
     * @return Configured duration, or `std::nullopt` to apply each node's
     *         `[geo] long_term_rewrite_max_interval`.
     */
    [[nodiscard]] std::optional<std::chrono::microseconds> LongTermRewriteMaxInterval() const noexcept {
        return geo_durations_.long_term_rewrite_max_interval;
    }

    /**
     * @brief Sets the longest wait between two long-term rewrites of a
     *        partition of the geo topic.
     *
     * A quiet partition waits the longest, so its shadow topics in other
     * datacenters are about this far behind.
     * @param long_term_rewrite_max_interval Duration of at least 1 s.
     * @return Reference to this options object.
     * @throws std::invalid_argument if @p long_term_rewrite_max_interval is
     *         negative.
     */
    TopicCreateOptions &SetLongTermRewriteMaxInterval(std::chrono::microseconds long_term_rewrite_max_interval) {
        geo_durations_.long_term_rewrite_max_interval = detail::GeoTopicDuration(long_term_rewrite_max_interval);
        return *this;
    }

    /**
     * @brief Returns the memory each node keeps for what the topic's reads
     *        fetch from the object store.
     * @return Configured bytes, or `std::nullopt` to apply each node's
     *         `[tiered_storage] read_cache_size`.
     */
    [[nodiscard]] std::optional<std::uint64_t> ReadCacheSize() const noexcept { return read_cache_.read_cache_size; }

    /**
     * @brief Sets the memory each node keeps for what the topic's reads fetch
     *        from the object store.
     *
     * The bytes are divided between the topic's partitions. Each share is a
     * limit within the read cache of its shard, not a reservation.
     * @param read_cache_size Bytes, zero or at least 512 KiB. Zero keeps
     *        nothing that the reads fetch.
     * @return Reference to this options object.
     */
    TopicCreateOptions &SetReadCacheSize(std::uint64_t read_cache_size) noexcept {
        read_cache_.read_cache_size = read_cache_size;
        return *this;
    }

    /**
     * @brief Returns the most bytes that readahead fetches in front of a
     *        sequential reader of the topic.
     * @return Configured bytes, or `std::nullopt` to apply each node's
     *         `[tiered_storage] read_ahead`.
     */
    [[nodiscard]] std::optional<std::uint64_t> ReadAhead() const noexcept { return read_cache_.read_ahead; }

    /**
     * @brief Sets the most bytes that readahead fetches in front of a
     *        sequential reader of the topic.
     * @param read_ahead Bytes, zero or at least 128 KiB. Zero turns readahead
     *        off.
     * @return Reference to this options object.
     * @note When the topic also sets a read cache size other than zero, the
     *       server refuses a readahead above an eighth of it.
     */
    TopicCreateOptions &SetReadAhead(std::uint64_t read_ahead) noexcept {
        read_cache_.read_ahead = read_ahead;
        return *this;
    }

    /**
     * @brief Returns additional topic settings as key-value pairs.
     *
     * Use this for supported settings that do not have a dedicated setter.
     * @return Ordered map of setting names and values.
     * @note A dedicated setter takes precedence when it configures the same
     *       setting.
     */
    [[nodiscard]] const std::map<std::string, std::string> &RawEntries() const noexcept { return raw_; }

    /**
     * @brief Adds or replaces additional topic settings.
     * @param entries Setting names and values to add.
     * @return Reference to this options object.
     * @note Unsupported names and invalid values are rejected when the topic is
     *       created. Use SetPartitionsCount() rather than an entry for the
     *       partition count.
     */
    TopicCreateOptions &SetRawEntries(const std::map<std::string, std::string> &entries) {
        for (const auto &entry : entries) {
            raw_.insert_or_assign(entry.first, entry.second);
        }
        return *this;
    }
    /**
     * @brief Adds or replaces additional topic settings.
     * @param entries Setting names and values to move into this options object.
     * @return Reference to this options object.
     * @see SetRawEntries(const std::map<std::string, std::string>&)
     */
    TopicCreateOptions &SetRawEntries(std::map<std::string, std::string> &&entries) {
        while (!entries.empty()) {
            auto node = entries.extract(entries.begin());
            raw_.erase(node.key());
            raw_.insert(std::move(node));
        }
        return *this;
    }

  private:
    std::optional<std::uint32_t> partitions_count_;
    std::optional<::iggy::CompressionAlgorithm> compression_algorithm_;
    std::optional<::iggy::Expiry> message_expiry_;
    std::optional<::iggy::MaxTopicSize> max_topic_size_;
    std::optional<std::uint64_t> segment_size_;
    std::optional<::iggy::Durability> durability_;
    std::optional<::iggy::Durability> consumer_offset_durability_;
    std::optional<::iggy::PartitionResizePolicy> partition_resize_policy_;
    std::optional<std::uint32_t> messages_required_to_save_;
    std::optional<std::uint64_t> size_of_messages_required_to_save_;
    std::optional<bool> preallocate_segments_;
    std::optional<std::uint32_t> replication_factor_;
    std::optional<::iggy::Expiry> segment_max_age_;
    std::optional<bool> tiered_storage_;
    std::optional<::iggy::Expiry> local_retention_age_;
    std::optional<::iggy::MaxTopicSize> local_retention_size_;
    std::optional<::iggy::TopicType> topic_type_;
    std::optional<::iggy::GeoMode> geo_mode_;
    detail::GeoTopicDurations geo_durations_;
    detail::TopicReadCache read_cache_;
    std::map<std::string, std::string> raw_;

    friend class IggyBlockingClient;
};

/**
 * @brief Options for updating a topic.
 *
 * Use this class to change a topic's mutable settings. Leave a setting unset
 * to retain its current value, or name it in Reset() to return it to the
 * server default. Topic creation settings, such as the compression
 * algorithm, partition count, and segment size, cannot be changed after the
 * topic is created.
 *
 * Use the typed setters for supported settings. SetRawEntries() can configure
 * other supported mutable settings. When both configure the same setting, the
 * typed setting takes precedence. An update must change at least one setting,
 * and must not both set and reset the same one.
 *
 * SetGeoMode(), the durations from SetFreshUploadInterval() to
 * SetLongTermRewriteMaxInterval() and the read cache settings
 * SetReadCacheSize() and SetReadAhead() have no default, so none of them can
 * be reset: a reset fails with OptionNotResettable. With the local retention
 * settings they are the only settings an update can change on a geo topic.
 * The server refuses a mode or a duration on a normal topic with
 * InvalidOptionValue, while the read cache settings apply to any topic. A zero
 * duration or size is a value, sent as zero.
 *
 * Reset eligibility is checked before sending unless the update includes raw
 * entries or raw reset names, in which case the server checks it.
 */
class TopicUpdateOptions final {
  public:
    TopicUpdateOptions() = default;

    /**
     * @brief Returns the requested topic name.
     * @return New name, or `std::nullopt` when this update keeps the name.
     */
    [[nodiscard]] const std::optional<std::string> &Name() const noexcept { return name_; }

    /**
     * @brief Renames the topic.
     * @param name New topic name, unique within its stream.
     * @return Reference to this options object.
     */
    TopicUpdateOptions &SetName(std::string name) {
        name_ = std::move(name);
        return *this;
    }

    /**
     * @brief Returns the requested message retention update.
     * @return Expiry policy to apply, or `std::nullopt` when this update leaves
     *         retention unchanged.
     */
    [[nodiscard]] const std::optional<::iggy::Expiry> &MessageExpiry() const noexcept { return message_expiry_; }

    /**
     * @brief Sets the message retention policy.
     * @param message_expiry Expiry policy to apply. Expiry::ServerDefault()
     *        leaves the current policy unchanged. Use
     *        Reset(TopicOptionKey::MessageExpiry) to return to the default.
     * @return Reference to this options object.
     */
    TopicUpdateOptions &SetMessageExpiry(::iggy::Expiry message_expiry) {
        if (message_expiry.Kind() == "server_default") {
            message_expiry_.reset();
        } else {
            message_expiry_ = std::move(message_expiry);
        }
        return *this;
    }

    /**
     * @brief Returns the requested maximum retained-size update.
     * @return Size limit to apply, or `std::nullopt` when this update leaves
     *         the limit unchanged.
     */
    [[nodiscard]] const std::optional<::iggy::MaxTopicSize> &MaxTopicSize() const noexcept { return max_topic_size_; }

    /**
     * @brief Sets the maximum retained topic size.
     * @param max_topic_size Maximum size to retain. MaxTopicSize::ServerDefault()
     *        leaves the current limit unchanged. Use
     *        Reset(TopicOptionKey::MaxTopicSize) to return to the default.
     * @return Reference to this options object.
     */
    TopicUpdateOptions &SetMaxTopicSize(::iggy::MaxTopicSize max_topic_size) {
        if (max_topic_size.Value() == "server_default") {
            max_topic_size_.reset();
        } else {
            max_topic_size_ = std::move(max_topic_size);
        }
        return *this;
    }

    /**
     * @brief Returns whether sealed segments move to the object store.
     * @return `true` when this update turns tiered storage on, or
     *         `std::nullopt` when it leaves the setting unchanged.
     */
    [[nodiscard]] std::optional<bool> TieredStorage() const noexcept { return tiered_storage_; }

    /**
     * @brief Turns tiered storage on.
     * @param tiered_storage `true` to move sealed segments to the object
     *        store.
     * @return Reference to this options object.
     * @note The server refuses `false`: an update never turns tiered storage
     *       off. It refuses `true` with FeatureUnavailable until it tiers
     *       topics.
     */
    TopicUpdateOptions &SetTieredStorage(bool tiered_storage) noexcept {
        tiered_storage_ = tiered_storage;
        return *this;
    }

    /**
     * @brief Returns the requested local retention age update.
     * @return Age to apply, or `std::nullopt` when this update leaves it
     *         unchanged.
     */
    [[nodiscard]] const std::optional<::iggy::Expiry> &LocalRetentionAge() const noexcept {
        return local_retention_age_;
    }

    /**
     * @brief Sets how long a tiered topic keeps an uploaded segment on local
     *        disk.
     * @param local_retention_age Age to keep an uploaded segment on local
     *        disk. Expiry::ServerDefault() leaves the current age unchanged.
     *        Use Reset(TopicOptionKey::LocalRetentionAge) to return to the
     *        default.
     * @return Reference to this options object.
     * @note The server refuses an age above a finite message expiry.
     */
    TopicUpdateOptions &SetLocalRetentionAge(::iggy::Expiry local_retention_age) {
        if (local_retention_age.Kind() == "server_default") {
            local_retention_age_.reset();
        } else {
            local_retention_age_ = std::move(local_retention_age);
        }
        return *this;
    }

    /**
     * @brief Returns the requested local retention size update.
     * @return Size limit to apply, or `std::nullopt` when this update leaves
     *         it unchanged.
     */
    [[nodiscard]] const std::optional<::iggy::MaxTopicSize> &LocalRetentionSize() const noexcept {
        return local_retention_size_;
    }

    /**
     * @brief Sets the cap on the uploaded segments a tiered topic keeps on
     *        local disk.
     * @param local_retention_size Size of uploaded segments to keep on local
     *        disk. MaxTopicSize::ServerDefault() leaves the current limit
     *        unchanged. Use Reset(TopicOptionKey::LocalRetentionSize) to
     *        return to the default.
     * @return Reference to this options object.
     * @note The server refuses a size above a finite maximum topic size.
     */
    TopicUpdateOptions &SetLocalRetentionSize(::iggy::MaxTopicSize local_retention_size) {
        if (local_retention_size.Value() == "server_default") {
            local_retention_size_.reset();
        } else {
            local_retention_size_ = std::move(local_retention_size);
        }
        return *this;
    }

    /**
     * @brief Returns the requested fresh upload interval of a geo topic.
     * @return Duration to apply, or `std::nullopt` when this update leaves it
     *         unchanged.
     */
    [[nodiscard]] std::optional<std::chrono::microseconds> FreshUploadInterval() const noexcept {
        return geo_durations_.fresh_upload_interval;
    }

    /**
     * @brief Sets the longest time a send to the geo topic waits for the
     *        upload of its fresh object to start.
     * @param fresh_upload_interval Duration from zero to 10 s.
     * @return Reference to this options object.
     * @throws std::invalid_argument if @p fresh_upload_interval is negative.
     */
    TopicUpdateOptions &SetFreshUploadInterval(std::chrono::microseconds fresh_upload_interval) {
        geo_durations_.fresh_upload_interval = detail::GeoTopicDuration(fresh_upload_interval);
        return *this;
    }

    /**
     * @brief Returns the requested consumer offset upload interval of a geo
     *        topic.
     * @return Duration to apply, or `std::nullopt` when this update leaves it
     *         unchanged.
     */
    [[nodiscard]] std::optional<std::chrono::microseconds> ConsumerOffsetUploadInterval() const noexcept {
        return geo_durations_.consumer_offset_upload_interval;
    }

    /**
     * @brief Sets the shortest time between two uploads of the positions that
     *        the offset stores of the geo topic's consumer groups wait for.
     * @param consumer_offset_upload_interval Duration from zero to 1 s. Zero
     *        answers such a store at its local commit.
     * @return Reference to this options object.
     * @throws std::invalid_argument if @p consumer_offset_upload_interval is
     *         negative.
     */
    TopicUpdateOptions &SetConsumerOffsetUploadInterval(std::chrono::microseconds consumer_offset_upload_interval) {
        geo_durations_.consumer_offset_upload_interval = detail::GeoTopicDuration(consumer_offset_upload_interval);
        return *this;
    }

    /**
     * @brief Returns the requested positions publish interval of a geo topic.
     * @return Duration to apply, or `std::nullopt` when this update leaves it
     *         unchanged.
     */
    [[nodiscard]] std::optional<std::chrono::microseconds> PositionsPublishInterval() const noexcept {
        return geo_durations_.positions_publish_interval;
    }

    /**
     * @brief Sets how often a node uploads the changed positions of the geo
     *        topic's consumer groups.
     * @param positions_publish_interval Duration longer than zero.
     * @return Reference to this options object.
     * @throws std::invalid_argument if @p positions_publish_interval is
     *         negative.
     */
    TopicUpdateOptions &SetPositionsPublishInterval(std::chrono::microseconds positions_publish_interval) {
        geo_durations_.positions_publish_interval = detail::GeoTopicDuration(positions_publish_interval);
        return *this;
    }

    /**
     * @brief Returns the requested tombstone grace of a geo topic.
     * @return Duration to apply, or `std::nullopt` when this update leaves it
     *         unchanged.
     */
    [[nodiscard]] std::optional<std::chrono::microseconds> TombstoneGrace() const noexcept {
        return geo_durations_.tombstone_grace;
    }

    /**
     * @brief Sets how long the tombstone and the objects of the geo topic stay
     *        in the object store after it is deleted.
     * @param tombstone_grace Duration longer than zero.
     * @return Reference to this options object.
     * @throws std::invalid_argument if @p tombstone_grace is negative.
     */
    TopicUpdateOptions &SetTombstoneGrace(std::chrono::microseconds tombstone_grace) {
        geo_durations_.tombstone_grace = detail::GeoTopicDuration(tombstone_grace);
        return *this;
    }

    /**
     * @brief Returns the requested positions resume timeout of a geo topic.
     * @return Duration to apply, or `std::nullopt` when this update leaves it
     *         unchanged.
     */
    [[nodiscard]] std::optional<std::chrono::microseconds> PositionsResumeTimeout() const noexcept {
        return geo_durations_.positions_resume_timeout;
    }

    /**
     * @brief Sets how long, after a node starts, the group polls of the geo
     *        topic wait for the positions of the geo peers.
     * @param positions_resume_timeout Duration to wait. Zero does not wait.
     * @return Reference to this options object.
     * @throws std::invalid_argument if @p positions_resume_timeout is negative.
     */
    TopicUpdateOptions &SetPositionsResumeTimeout(std::chrono::microseconds positions_resume_timeout) {
        geo_durations_.positions_resume_timeout = detail::GeoTopicDuration(positions_resume_timeout);
        return *this;
    }

    /**
     * @brief Returns the requested long-term rewrite interval of a geo topic.
     * @return Duration to apply, or `std::nullopt` when this update leaves it
     *         unchanged.
     */
    [[nodiscard]] std::optional<std::chrono::microseconds> LongTermRewriteMaxInterval() const noexcept {
        return geo_durations_.long_term_rewrite_max_interval;
    }

    /**
     * @brief Sets the longest wait between two long-term rewrites of a
     *        partition of the geo topic.
     * @param long_term_rewrite_max_interval Duration of at least 1 s.
     * @return Reference to this options object.
     * @throws std::invalid_argument if @p long_term_rewrite_max_interval is
     *         negative.
     */
    TopicUpdateOptions &SetLongTermRewriteMaxInterval(std::chrono::microseconds long_term_rewrite_max_interval) {
        geo_durations_.long_term_rewrite_max_interval = detail::GeoTopicDuration(long_term_rewrite_max_interval);
        return *this;
    }

    /**
     * @brief Returns the mode this update switches the geo topic to.
     * @return Requested mode, or `std::nullopt` when this update keeps it.
     */
    [[nodiscard]] std::optional<::iggy::GeoMode> GeoMode() const noexcept { return geo_mode_; }

    /**
     * @brief Switches how the geo topic writes its messages.
     * @param geo_mode Mode to switch to.
     * @return Reference to this options object.
     * @note The server switches only between GeoMode::Geo and
     *       GeoMode::GeoTiered, and the topic stays Durability::Persisted.
     *       It refuses any other change of mode, and a mode on a normal topic, with
     *       InvalidOptionValue. A mode cannot be reset.
     */
    TopicUpdateOptions &SetGeoMode(::iggy::GeoMode geo_mode) noexcept {
        geo_mode_ = geo_mode;
        return *this;
    }

    /**
     * @brief Returns the requested read cache size of the topic.
     * @return Bytes to apply, or `std::nullopt` when this update leaves it
     *         unchanged.
     */
    [[nodiscard]] std::optional<std::uint64_t> ReadCacheSize() const noexcept { return read_cache_.read_cache_size; }

    /**
     * @brief Sets the memory each node keeps for what the topic's reads fetch
     *        from the object store.
     * @param read_cache_size Bytes, zero or at least 512 KiB. Zero keeps
     *        nothing that the reads fetch.
     * @return Reference to this options object.
     */
    TopicUpdateOptions &SetReadCacheSize(std::uint64_t read_cache_size) noexcept {
        read_cache_.read_cache_size = read_cache_size;
        return *this;
    }

    /**
     * @brief Returns the requested readahead of the topic.
     * @return Bytes to apply, or `std::nullopt` when this update leaves it
     *         unchanged.
     */
    [[nodiscard]] std::optional<std::uint64_t> ReadAhead() const noexcept { return read_cache_.read_ahead; }

    /**
     * @brief Sets the most bytes that readahead fetches in front of a
     *        sequential reader of the topic.
     * @param read_ahead Bytes, zero or at least 128 KiB. Zero turns readahead
     *        off.
     * @return Reference to this options object.
     * @note When the topic also sets a read cache size other than zero, the
     *       server refuses a readahead above an eighth of it.
     */
    TopicUpdateOptions &SetReadAhead(std::uint64_t read_ahead) noexcept {
        read_cache_.read_ahead = read_ahead;
        return *this;
    }

    /**
     * @brief Returns additional mutable topic settings as key-value pairs.
     *
     * Use this for supported settings that do not have a dedicated setter.
     * @return Ordered map of setting names and values.
     * @note A dedicated setter takes precedence when it configures the same
     *       setting.
     */
    [[nodiscard]] const std::map<std::string, std::string> &RawEntries() const noexcept { return raw_; }

    /**
     * @brief Adds or replaces additional mutable topic settings.
     * @param entries Setting names and values to add.
     * @return Reference to this options object.
     * @note Unsupported, immutable, or invalid settings are rejected when the
     *       topic is updated.
     */
    TopicUpdateOptions &SetRawEntries(const std::map<std::string, std::string> &entries) {
        for (const auto &entry : entries) {
            raw_.insert_or_assign(entry.first, entry.second);
        }
        return *this;
    }
    /**
     * @brief Adds or replaces additional mutable topic settings.
     * @param entries Setting names and values to move into this options object.
     * @return Reference to this options object.
     * @see SetRawEntries(const std::map<std::string, std::string>&)
     */
    TopicUpdateOptions &SetRawEntries(std::map<std::string, std::string> &&entries) {
        while (!entries.empty()) {
            auto node = entries.extract(entries.begin());
            raw_.erase(node.key());
            raw_.insert(std::move(node));
        }
        return *this;
    }

    /**
     * @brief Returns the settings this update resets to their defaults.
     * @return Keys to reset, ordered by catalog position.
     */
    [[nodiscard]] const std::set<TopicOptionKey> &ResetKeys() const noexcept { return reset_; }

    /**
     * @brief Resets a setting to its server default.
     * @param key Setting to reset. Only MessageExpiry, MaxTopicSize,
     *        LocalRetentionAge, and LocalRetentionSize are resettable.
     *        UpdateTopic() refuses any other key.
     * @return Reference to this options object.
     */
    TopicUpdateOptions &Reset(TopicOptionKey key) {
        reset_.insert(key);
        return *this;
    }

    /**
     * @brief Returns the settings this update resets by name.
     * @return Names to reset, for keys newer than this SDK build.
     */
    [[nodiscard]] const std::set<std::string> &RawResetKeys() const noexcept { return raw_reset_; }

    /**
     * @brief Resets a setting by name to its server default.
     *
     * Use this for keys newer than this SDK build. The server decides whether
     * the key exists and may be reset.
     * @param key Setting name to reset.
     * @return Reference to this options object.
     */
    TopicUpdateOptions &RawReset(std::string key) {
        raw_reset_.insert(std::move(key));
        return *this;
    }

  private:
    std::optional<std::string> name_;
    std::optional<::iggy::Expiry> message_expiry_;
    std::optional<::iggy::MaxTopicSize> max_topic_size_;
    std::optional<bool> tiered_storage_;
    std::optional<::iggy::Expiry> local_retention_age_;
    std::optional<::iggy::MaxTopicSize> local_retention_size_;
    detail::GeoTopicDurations geo_durations_;
    std::optional<::iggy::GeoMode> geo_mode_;
    detail::TopicReadCache read_cache_;
    std::map<std::string, std::string> raw_;
    std::set<TopicOptionKey> reset_;
    std::set<std::string> raw_reset_;

    friend class IggyBlockingClient;
};

/**
 * @brief Options for creating a stream.
 *
 * A stream may carry its own 32-byte data encryption key. The key must be 32
 * random bytes, never derived from a password, because reads expose its
 * fingerprint. It travels inside the create request over whatever transport
 * the client uses, so protecting it in transit with TLS is the caller's
 * responsibility. The server stores the key wrapped and never returns it:
 * reads report only its source and fingerprints. Without a key, a server with
 * encryption enabled generates one for the stream.
 *
 * An invalid key is refused by CreateStream() before anything is sent. This
 * type never prints or logs the key.
 */
class StreamCreateOptions final {
  public:
    StreamCreateOptions() = default;

    /**
     * @brief Returns whether this create carries an encryption key.
     * @return `true` after SetEncryptionKey() or SetEncryptionKeyBase64().
     */
    [[nodiscard]] bool HasEncryptionKey() const noexcept {
        return encryption_key_.has_value() || encryption_key_base64_.has_value();
    }

    /**
     * @brief Sets the stream's data encryption key from raw bytes.
     * @param key Exactly 32 random bytes. CreateStream() refuses any other
     *        length with invalid_encryption_key.
     * @return Reference to this options object.
     */
    StreamCreateOptions &SetEncryptionKey(const std::vector<std::uint8_t> &key) {
        encryption_key_ = key;
        encryption_key_base64_.reset();
        return *this;
    }

    /**
     * @brief Sets the stream's data encryption key from its base64 text.
     * @param key Canonical standard padded base64 of exactly 32 bytes.
     *        CreateStream() refuses whitespace, the URL-safe alphabet, missing
     *        padding, and noncanonical trailing bits with
     *        invalid_encryption_key.
     * @return Reference to this options object.
     */
    StreamCreateOptions &SetEncryptionKeyBase64(std::string key) {
        encryption_key_base64_ = std::move(key);
        encryption_key_.reset();
        return *this;
    }

    /**
     * @brief Returns additional stream settings as key-value pairs.
     * @return Ordered map of setting names and values.
     * @note A dedicated setter takes precedence when it configures the same
     *       setting.
     */
    [[nodiscard]] const std::map<std::string, std::string> &RawEntries() const noexcept { return raw_; }

    /**
     * @brief Adds or replaces additional stream settings.
     *
     * Use this for keys newer than this SDK build. Unsupported names and
     * invalid values are rejected when the stream is created.
     * @param entries Setting names and values to add.
     * @return Reference to this options object.
     */
    StreamCreateOptions &SetRawEntries(const std::map<std::string, std::string> &entries) {
        for (const auto &entry : entries) {
            raw_.insert_or_assign(entry.first, entry.second);
        }
        return *this;
    }
    /**
     * @brief Adds or replaces additional stream settings.
     * @param entries Setting names and values to move into this options object.
     * @return Reference to this options object.
     * @see SetRawEntries(const std::map<std::string, std::string>&)
     */
    StreamCreateOptions &SetRawEntries(std::map<std::string, std::string> &&entries) {
        while (!entries.empty()) {
            auto node = entries.extract(entries.begin());
            raw_.erase(node.key());
            raw_.insert(std::move(node));
        }
        return *this;
    }

  private:
    std::optional<std::vector<std::uint8_t>> encryption_key_;
    std::optional<std::string> encryption_key_base64_;
    std::map<std::string, std::string> raw_;

    friend class IggyBlockingClient;
};

/**
 * @brief Options for updating a stream.
 *
 * Leave a setting unset to retain its current value. The name is the only
 * updatable stream setting, and no stream setting is resettable. Reset
 * eligibility is checked before sending unless the update includes raw entries
 * or raw reset names, in which case the server checks it. RawReset() names keys
 * newer than this SDK build. An update must change at least one setting.
 */
class StreamUpdateOptions final {
  public:
    StreamUpdateOptions() = default;

    /**
     * @brief Returns the requested stream name.
     * @return New name, or `std::nullopt` when this update keeps the name.
     */
    [[nodiscard]] const std::optional<std::string> &Name() const noexcept { return name_; }

    /**
     * @brief Renames the stream.
     * @param name New unique stream name.
     * @return Reference to this options object.
     */
    StreamUpdateOptions &SetName(std::string name) {
        name_ = std::move(name);
        return *this;
    }

    /**
     * @brief Returns the requested stream settings as key-value pairs.
     * @return Ordered map of setting names and values.
     */
    [[nodiscard]] const std::map<std::string, std::string> &RawEntries() const noexcept { return raw_; }

    /**
     * @brief Adds or replaces requested stream settings.
     *
     * Use this for updatable keys newer than this SDK build. Unsupported or
     * immutable settings are rejected when the stream is updated.
     * @param entries Setting names and values to add.
     * @return Reference to this options object.
     */
    StreamUpdateOptions &SetRawEntries(const std::map<std::string, std::string> &entries) {
        for (const auto &entry : entries) {
            raw_.insert_or_assign(entry.first, entry.second);
        }
        return *this;
    }
    /**
     * @brief Adds or replaces requested stream settings.
     * @param entries Setting names and values to move into this options object.
     * @return Reference to this options object.
     * @see SetRawEntries(const std::map<std::string, std::string>&)
     */
    StreamUpdateOptions &SetRawEntries(std::map<std::string, std::string> &&entries) {
        while (!entries.empty()) {
            auto node = entries.extract(entries.begin());
            raw_.erase(node.key());
            raw_.insert(std::move(node));
        }
        return *this;
    }

    /**
     * @brief Returns the settings this update resets to their defaults.
     * @return Keys to reset, ordered by catalog position.
     */
    [[nodiscard]] const std::set<StreamOptionKey> &ResetKeys() const noexcept { return reset_; }

    /**
     * @brief Requests a reset of a stream setting.
     * @param key Setting to reset. No stream key is resettable in this
     *        release, so UpdateStream() refuses every reset.
     * @return Reference to this options object.
     */
    StreamUpdateOptions &Reset(StreamOptionKey key) {
        reset_.insert(key);
        return *this;
    }

    /**
     * @brief Returns the settings this update resets by name.
     * @return Names to reset, for keys newer than this SDK build.
     */
    [[nodiscard]] const std::set<std::string> &RawResetKeys() const noexcept { return raw_reset_; }

    /**
     * @brief Resets a setting by name to its server default.
     *
     * Use this for keys newer than this SDK build. The server decides whether
     * the key exists and may be reset.
     * @param key Setting name to reset.
     * @return Reference to this options object.
     */
    StreamUpdateOptions &RawReset(std::string key) {
        raw_reset_.insert(std::move(key));
        return *this;
    }

  private:
    std::optional<std::string> name_;
    std::map<std::string, std::string> raw_;
    std::set<StreamOptionKey> reset_;
    std::set<std::string> raw_reset_;

    friend class IggyBlockingClient;
};

/**
 * @brief Options for creating a user.
 *
 * No typed user setting exists yet. The type exists so a future setting is
 * a new setter rather than a signature change.
 */
class UserCreateOptions final {
  public:
    UserCreateOptions() = default;

    /**
     * @brief Returns additional user settings as key-value pairs.
     * @return Ordered map of setting names and values.
     */
    [[nodiscard]] const std::map<std::string, std::string> &RawEntries() const noexcept { return raw_; }

    /**
     * @brief Adds or replaces additional user settings.
     *
     * Use this for keys newer than this SDK build. Unsupported names and
     * invalid values are rejected when the user is created.
     * @param entries Setting names and values to add.
     * @return Reference to this options object.
     */
    UserCreateOptions &SetRawEntries(const std::map<std::string, std::string> &entries) {
        for (const auto &entry : entries) {
            raw_.insert_or_assign(entry.first, entry.second);
        }
        return *this;
    }
    /**
     * @brief Adds or replaces additional user settings.
     * @param entries Setting names and values to move into this options object.
     * @return Reference to this options object.
     * @see SetRawEntries(const std::map<std::string, std::string>&)
     */
    UserCreateOptions &SetRawEntries(std::map<std::string, std::string> &&entries) {
        while (!entries.empty()) {
            auto node = entries.extract(entries.begin());
            raw_.erase(node.key());
            raw_.insert(std::move(node));
        }
        return *this;
    }

  private:
    std::map<std::string, std::string> raw_;

    friend class IggyBlockingClient;
};

/**
 * @brief Options for updating a user.
 *
 * Updating a user patches only the supplied settings. Omitted settings remain
 * unchanged. No user setting is resettable. Reset eligibility is checked before
 * sending unless the update includes raw entries or raw reset names, in which
 * case the server checks it. RawReset() names keys newer than this SDK build.
 * An update must change at least one setting.
 */
class UserUpdateOptions final {
  public:
    /** @brief Creates an update with no requested user settings. */
    UserUpdateOptions() = default;

    /**
     * @brief Returns the requested user name.
     * @return New name, or `std::nullopt` when this update keeps the name.
     */
    [[nodiscard]] const std::optional<std::string> &Username() const noexcept { return username_; }

    /**
     * @brief Renames the user.
     *
     * Renaming the authenticated user also updates the credentials the client
     * uses when it reconnects.
     * @param username New unique user name, 3 to 50 bytes.
     * @return Reference to this options object.
     */
    UserUpdateOptions &SetUsername(std::string username) {
        username_ = std::move(username);
        return *this;
    }

    /**
     * @brief Returns the requested authentication status.
     * @return New status, or `std::nullopt` when this update keeps the status.
     */
    [[nodiscard]] std::optional<UserStatus> Status() const noexcept { return status_; }

    /**
     * @brief Sets the user's authentication status.
     * @param status New status. Deactivating a user ends its sessions.
     * @return Reference to this options object.
     */
    UserUpdateOptions &SetStatus(UserStatus status) noexcept {
        status_ = status;
        return *this;
    }

    /**
     * @brief Returns the requested user settings as key-value pairs.
     * @return Ordered map of setting names and values.
     */
    [[nodiscard]] const std::map<std::string, std::string> &RawEntries() const noexcept { return raw_; }

    /**
     * @brief Adds or replaces requested user settings.
     *
     * Use this for updatable keys newer than this SDK build. Unsupported or
     * immutable settings are rejected when the user is updated.
     * @param entries Setting names and values to add.
     * @return Reference to this options object.
     */
    UserUpdateOptions &SetRawEntries(const std::map<std::string, std::string> &entries) {
        for (const auto &entry : entries) {
            raw_.insert_or_assign(entry.first, entry.second);
        }
        return *this;
    }
    /**
     * @brief Adds or replaces requested user settings.
     * @param entries Setting names and values to move into this options object.
     * @return Reference to this options object.
     * @see SetRawEntries(const std::map<std::string, std::string>&)
     */
    UserUpdateOptions &SetRawEntries(std::map<std::string, std::string> &&entries) {
        while (!entries.empty()) {
            auto node = entries.extract(entries.begin());
            raw_.erase(node.key());
            raw_.insert(std::move(node));
        }
        return *this;
    }

    /**
     * @brief Returns the settings this update resets to their defaults.
     * @return Keys to reset, ordered by catalog position.
     */
    [[nodiscard]] const std::set<UserOptionKey> &ResetKeys() const noexcept { return reset_; }

    /**
     * @brief Requests a reset of a user setting.
     * @param key Setting to reset. No user key is resettable in this release,
     *        so UpdateUser() refuses every reset.
     * @return Reference to this options object.
     */
    UserUpdateOptions &Reset(UserOptionKey key) {
        reset_.insert(key);
        return *this;
    }

    /**
     * @brief Returns the settings this update resets by name.
     * @return Names to reset, for keys newer than this SDK build.
     */
    [[nodiscard]] const std::set<std::string> &RawResetKeys() const noexcept { return raw_reset_; }

    /**
     * @brief Resets a setting by name to its server default.
     *
     * Use this for keys newer than this SDK build. The server decides whether
     * the key exists and may be reset.
     * @param key Setting name to reset.
     * @return Reference to this options object.
     */
    UserUpdateOptions &RawReset(std::string key) {
        raw_reset_.insert(std::move(key));
        return *this;
    }

  private:
    std::optional<std::string> username_;
    std::optional<UserStatus> status_;
    std::map<std::string, std::string> raw_;
    std::set<UserOptionKey> reset_;
    std::set<std::string> raw_reset_;

    friend class IggyBlockingClient;
};

/**
 * @brief Resource kind whose option catalog DescribeOptions() serves.
 */
enum class OptionsScope : std::uint8_t {
    Topic  = 1,
    Stream = 2,
    User   = 3,
};

constexpr std::string_view to_string(const OptionsScope scope) {
    switch (scope) {
        case OptionsScope::Topic:
            return "topic";
        case OptionsScope::Stream:
            return "stream";
        case OptionsScope::User:
            return "user";
    }
    throw std::invalid_argument("Unknown options scope");
}

/**
 * @brief One key of a resource's option catalog.
 *
 * DescribeOptions() returns these values. The flags say what a create or an
 * update accepts for the key: binary transports report a refused key by error
 * code only, so this is the discovery surface for valid keys.
 */
class OptionSpec final {
  public:
    /**
     * @brief Returns the option key.
     * @return Key name owned by this value.
     */
    [[nodiscard]] const std::string &Key() const noexcept { return key_; }

    /**
     * @brief Returns the kind the value is encoded under.
     * @return Header kind of the value and of DefaultValue().
     */
    [[nodiscard]] HeaderKind Kind() const noexcept { return kind_; }

    /**
     * @brief Returns the key's default in Kind()'s encoding.
     * @return Encoded default, empty when the key has no default.
     */
    [[nodiscard]] const std::vector<std::uint8_t> &DefaultValue() const noexcept { return default_value_; }

    /**
     * @brief Returns the human-readable description.
     * @return Description owned by this value.
     */
    [[nodiscard]] const std::string &Description() const noexcept { return description_; }

    /** @brief Returns whether an update may set the key. */
    [[nodiscard]] bool Updatable() const noexcept { return updatable_; }

    /** @brief Returns whether an update may reset the key to its default. */
    [[nodiscard]] bool Resettable() const noexcept { return resettable_; }

    /** @brief Returns whether the key is write-only and never returned. */
    [[nodiscard]] bool Secret() const noexcept { return secret_; }

    /** @brief Returns whether the server computes the key on reads only. */
    [[nodiscard]] bool ReadOnly() const noexcept { return read_only_; }

    /** @brief Returns whether a node that does not understand the key refuses to serve the resource. */
    [[nodiscard]] bool Critical() const noexcept { return critical_; }

  private:
    OptionSpec(std::string key,
               HeaderKind kind,
               std::vector<std::uint8_t> default_value,
               std::string description,
               bool updatable,
               bool resettable,
               bool secret,
               bool read_only,
               bool critical)
        : key_(std::move(key)),
          kind_(kind),
          default_value_(std::move(default_value)),
          description_(std::move(description)),
          updatable_(updatable),
          resettable_(resettable),
          secret_(secret),
          read_only_(read_only),
          critical_(critical) {}

    static OptionSpec FromFfi(ffi::OptionSpec spec);

    friend class IggyBlockingClient;

    std::string key_;
    HeaderKind kind_;
    std::vector<std::uint8_t> default_value_;
    std::string description_;
    bool updatable_;
    bool resettable_;
    bool secret_;
    bool read_only_;
    bool critical_;
};

/**
 * @brief Computes the fingerprint of a stream encryption key.
 *
 * The fingerprint is 16 lowercase hex characters, the same value reads
 * report through StreamDetails::EncryptionKeyFingerprint(). It is computed
 * locally and identifies a key without revealing it.
 *
 * @param key Exactly 32 raw key bytes.
 * @return Key fingerprint.
 * @throws IggyException with Kind() invalid_encryption_key when @p key is not
 *         32 bytes long. The message never contains key material.
 */
std::string EncryptionKeyFingerprint(const std::vector<std::uint8_t> &key);

/**
 * @brief Computes the fingerprint of a stream encryption key given as base64.
 *
 * Takes the same form as StreamCreateOptions::SetEncryptionKeyBase64().
 *
 * @param key_base64 Canonical standard padded base64 of exactly 32 bytes.
 * @return Key fingerprint.
 * @throws IggyException with Kind() invalid_encryption_key when @p key_base64
 *         is not canonical or does not decode to 32 bytes. The message never
 *         contains key material.
 */
std::string EncryptionKeyFingerprint(const std::string &key_base64);

/**
 * @brief Family of metadata change records and the unit of filtering.
 *
 * The values are the wire codes. A query without groups selects every group.
 */
enum class MetadataChangeGroup : std::uint8_t {
    Streams              = 1,
    Topics               = 2,
    Partitions           = 3,
    ConsumerGroups       = 4,
    ConsumerGroupMembers = 5,
    Users                = 6,
    PersonalAccessTokens = 7,
    Sessions             = 8,
};

constexpr std::string_view to_string(const MetadataChangeGroup group) {
    switch (group) {
        case MetadataChangeGroup::Streams:
            return "streams";
        case MetadataChangeGroup::Topics:
            return "topics";
        case MetadataChangeGroup::Partitions:
            return "partitions";
        case MetadataChangeGroup::ConsumerGroups:
            return "consumer_groups";
        case MetadataChangeGroup::ConsumerGroupMembers:
            return "consumer_group_members";
        case MetadataChangeGroup::Users:
            return "users";
        case MetadataChangeGroup::PersonalAccessTokens:
            return "personal_access_tokens";
        case MetadataChangeGroup::Sessions:
            return "sessions";
    }
    throw std::invalid_argument("Unknown metadata change group");
}

/**
 * @brief Kind of a metadata change record. The values are the wire codes.
 */
enum class MetadataChangeKind : std::uint8_t {
    StreamCreated                    = 1,
    StreamUpdated                    = 2,
    StreamDeleted                    = 3,
    TopicCreated                     = 10,
    TopicUpdated                     = 11,
    TopicDeleted                     = 12,
    PartitionsChanged                = 20,
    ConsumerGroupCreated             = 30,
    ConsumerGroupDeleted             = 31,
    ConsumerGroupMemberJoined        = 40,
    ConsumerGroupMemberLeft          = 41,
    ConsumerGroupPartitionHandedOver = 42,
    UserCreated                      = 50,
    UserUpdated                      = 51,
    UserDeleted                      = 52,
    UserPasswordChanged              = 53,
    UserPermissionsUpdated           = 54,
    PersonalAccessTokenCreated       = 60,
    PersonalAccessTokenDeleted       = 61,
    SessionRegistered                = 70,
    SessionClosed                    = 71,
};

constexpr std::string_view to_string(const MetadataChangeKind kind) {
    switch (kind) {
        case MetadataChangeKind::StreamCreated:
            return "stream_created";
        case MetadataChangeKind::StreamUpdated:
            return "stream_updated";
        case MetadataChangeKind::StreamDeleted:
            return "stream_deleted";
        case MetadataChangeKind::TopicCreated:
            return "topic_created";
        case MetadataChangeKind::TopicUpdated:
            return "topic_updated";
        case MetadataChangeKind::TopicDeleted:
            return "topic_deleted";
        case MetadataChangeKind::PartitionsChanged:
            return "partitions_changed";
        case MetadataChangeKind::ConsumerGroupCreated:
            return "consumer_group_created";
        case MetadataChangeKind::ConsumerGroupDeleted:
            return "consumer_group_deleted";
        case MetadataChangeKind::ConsumerGroupMemberJoined:
            return "consumer_group_member_joined";
        case MetadataChangeKind::ConsumerGroupMemberLeft:
            return "consumer_group_member_left";
        case MetadataChangeKind::ConsumerGroupPartitionHandedOver:
            return "consumer_group_partition_handed_over";
        case MetadataChangeKind::UserCreated:
            return "user_created";
        case MetadataChangeKind::UserUpdated:
            return "user_updated";
        case MetadataChangeKind::UserDeleted:
            return "user_deleted";
        case MetadataChangeKind::UserPasswordChanged:
            return "user_password_changed";
        case MetadataChangeKind::UserPermissionsUpdated:
            return "user_permissions_updated";
        case MetadataChangeKind::PersonalAccessTokenCreated:
            return "personal_access_token_created";
        case MetadataChangeKind::PersonalAccessTokenDeleted:
            return "personal_access_token_deleted";
        case MetadataChangeKind::SessionRegistered:
            return "session_registered";
        case MetadataChangeKind::SessionClosed:
            return "session_closed";
    }
    throw std::invalid_argument("Unknown metadata change kind");
}

/**
 * @brief Outcome of a metadata change query.
 */
enum class MetadataChangeStatus : std::uint8_t {
    Ok      = 0,  ///< Records or items after the requested position.
    Behind  = 1,  ///< The answering node has not applied the requested position yet. Retry later.
    Expired = 2,  ///< The node no longer holds every record after the position. Rebuild from current state.
    Reset   = 3,  ///< The position belongs to another history. Rebuild from current state.
};

constexpr std::string_view to_string(const MetadataChangeStatus status) {
    switch (status) {
        case MetadataChangeStatus::Ok:
            return "ok";
        case MetadataChangeStatus::Behind:
            return "behind";
        case MetadataChangeStatus::Expired:
            return "expired";
        case MetadataChangeStatus::Reset:
            return "reset";
    }
    throw std::invalid_argument("Unknown metadata change status");
}

/**
 * @brief Whether an answer pages change records or current state items.
 */
enum class MetadataChangePhase : std::uint8_t {
    Changes = 0,
    Current = 1,
};

constexpr std::string_view to_string(const MetadataChangePhase phase) {
    switch (phase) {
        case MetadataChangePhase::Changes:
            return "changes";
        case MetadataChangePhase::Current:
            return "current";
    }
    throw std::invalid_argument("Unknown metadata change phase");
}

/** @brief Why a consumer group member was removed. */
enum class MetadataMemberLeftReason : std::uint8_t {
    Left         = 0,
    SessionEnded = 1,
};

constexpr std::string_view to_string(const MetadataMemberLeftReason reason) {
    switch (reason) {
        case MetadataMemberLeftReason::Left:
            return "left";
        case MetadataMemberLeftReason::SessionEnded:
            return "session_ended";
    }
    throw std::invalid_argument("Unknown member left reason");
}

/** @brief Why a personal access token was removed. */
enum class MetadataTokenDeletedReason : std::uint8_t {
    Deleted = 0,
    Expired = 1,
};

constexpr std::string_view to_string(const MetadataTokenDeletedReason reason) {
    switch (reason) {
        case MetadataTokenDeletedReason::Deleted:
            return "deleted";
        case MetadataTokenDeletedReason::Expired:
            return "expired";
    }
    throw std::invalid_argument("Unknown token deleted reason");
}

/** @brief Why a session was closed. */
enum class MetadataSessionClosedReason : std::uint8_t {
    Logout  = 0,
    Expired = 1,
    Revoked = 2,  ///< A user delete, deactivation, password change, or delete of the session's token.
};

constexpr std::string_view to_string(const MetadataSessionClosedReason reason) {
    switch (reason) {
        case MetadataSessionClosedReason::Logout:
            return "logout";
        case MetadataSessionClosedReason::Expired:
            return "expired";
        case MetadataSessionClosedReason::Revoked:
            return "revoked";
    }
    throw std::invalid_argument("Unknown session closed reason");
}

/** @brief Why a user's public permission set changed. */
enum class MetadataPermissionsUpdatedReason : std::uint8_t {
    Updated         = 0,  ///< UpdatePermissions() replaced the set.
    ResourceDeleted = 1,  ///< A stream or topic delete pruned the user's grants on it.
};

constexpr std::string_view to_string(const MetadataPermissionsUpdatedReason reason) {
    switch (reason) {
        case MetadataPermissionsUpdatedReason::Updated:
            return "updated";
        case MetadataPermissionsUpdatedReason::ResourceDeleted:
            return "resource_deleted";
    }
    throw std::invalid_argument("Unknown permissions updated reason");
}

/**
 * @brief Position of the last metadata change record a caller consumed.
 *
 * Persist ToString() and pass the cursor back through
 * MetadataChangesQuery::After() to read the records after it. Op() zero names
 * the beginning of the history LogId() identifies.
 */
class MetadataChangeCursor final {
  public:
    /**
     * @brief Parses the `mc1_` text form ToString() returns.
     * @param text Cursor text.
     * @return Parsed cursor.
     * @throws IggyException with Kind() invalid_command when @p text is not a
     *         canonical cursor. The message never contains the text.
     */
    static MetadataChangeCursor Parse(const std::string &text);

    /** @brief Returns the prepare checksum of op 1 of this history. */
    [[nodiscard]] absl::uint128 LogId() const noexcept { return log_id_; }

    /** @brief Returns the metadata operation of the consumed record. */
    [[nodiscard]] std::uint64_t Op() const noexcept { return op_; }

    /** @brief Returns the prepare checksum of Op(). */
    [[nodiscard]] absl::uint128 Checksum() const noexcept { return checksum_; }

    /** @brief Returns the position of the consumed record within Op(). */
    [[nodiscard]] std::uint32_t Ordinal() const noexcept { return ordinal_; }

    /** @brief Returns whether the cursor names the beginning of its history. */
    [[nodiscard]] bool IsZero() const noexcept { return op_ == 0; }

    /** @brief Returns the `mc1_` text form, `mc1_` and 59 characters of unpadded base64url. */
    [[nodiscard]] const std::string &ToString() const noexcept { return text_; }

    friend bool operator==(const MetadataChangeCursor &left, const MetadataChangeCursor &right) noexcept {
        return left.text_ == right.text_;
    }

    friend bool operator!=(const MetadataChangeCursor &left, const MetadataChangeCursor &right) noexcept {
        return !(left == right);
    }

  private:
    MetadataChangeCursor() = default;

    static MetadataChangeCursor FromFfi(ffi::MetadataChangeCursor cursor);

    friend class MetadataChanges;
    friend class MetadataCurrentPageToken;

    absl::uint128 log_id_{};
    std::uint64_t op_{};
    absl::uint128 checksum_{};
    std::uint32_t ordinal_{};
    std::string text_;
};

/**
 * @brief Continuation of a current state scan.
 *
 * Pass it back unchanged through MetadataChangesQuery::Current() with the
 * same groups to read the next page.
 */
class MetadataCurrentPageToken final {
  public:
    /**
     * @brief Parses the `cs1_` text form ToString() returns.
     * @param text Page token text.
     * @return Parsed page token.
     * @throws IggyException with Kind() invalid_command when @p text is not a
     *         canonical page token. The message never contains the text.
     */
    static MetadataCurrentPageToken Parse(const std::string &text);

    /** @brief Returns the `cs1_` text form. */
    [[nodiscard]] const std::string &ToString() const noexcept { return text_; }

    /** @brief Returns the position captured before the scan's first page. */
    [[nodiscard]] const MetadataChangeCursor &Anchor() const noexcept { return anchor_; }

    /** @brief Returns the highest head any page of the scan reported so far. */
    [[nodiscard]] std::uint64_t RequiredHead() const noexcept { return required_head_; }

    /** @brief Returns the groups the scan was started with, in code order. */
    [[nodiscard]] std::vector<MetadataChangeGroup> Groups() const {
        std::vector<MetadataChangeGroup> groups;
        for (std::uint8_t code = 1; code <= 8; ++code) {
            if ((groups_mask_ & (1U << (code - 1))) != 0) {
                groups.push_back(static_cast<MetadataChangeGroup>(code));
            }
        }
        return groups;
    }

    /** @brief Returns the group of the last item returned. */
    [[nodiscard]] MetadataChangeGroup LastGroup() const noexcept { return last_group_; }

    /** @brief Returns the key of the last item returned, in the page token key layout. */
    [[nodiscard]] const std::vector<std::uint8_t> &LastKey() const noexcept { return last_key_; }

  private:
    MetadataCurrentPageToken() = default;

    static MetadataCurrentPageToken FromFfi(ffi::MetadataCurrentPageToken token);

    friend class MetadataChanges;

    std::string text_;
    MetadataChangeCursor anchor_;
    std::uint64_t required_head_{};
    std::uint8_t groups_mask_{};
    MetadataChangeGroup last_group_{MetadataChangeGroup::Streams};
    std::vector<std::uint8_t> last_key_;
};

/**
 * @brief One read of the metadata change log or of the current state.
 *
 * Start with Earliest(), Latest(), After(), or Current(), then narrow the
 * read with the setters. IggyBlockingClient::GetMetadataChanges() refuses an
 * invalid query with Kind() invalid_command before anything is sent.
 */
class MetadataChangesQuery final {
  public:
    /** @brief Where the read starts. The values are the wire codes. */
    enum class Start : std::uint8_t {
        Earliest = 0,  ///< The oldest operation the requested groups still hold completely.
        Latest   = 1,  ///< No records, only a cursor at the newest retained record.
        After    = 2,  ///< The records after Cursor().
        Current  = 3,  ///< Current state pages, continuing after PageToken() when set.
    };

    static constexpr std::uint32_t kDefaultLimit = 100;
    static constexpr std::uint32_t kMaxLimit     = 1000;

    /** @brief Reads from the oldest operation the requested groups still hold completely. */
    static MetadataChangesQuery Earliest() { return MetadataChangesQuery(Start::Earliest); }

    /** @brief Reads no records and returns a cursor at the newest retained record to follow from. */
    static MetadataChangesQuery Latest() { return MetadataChangesQuery(Start::Latest); }

    /** @brief Reads the records after @p cursor. */
    static MetadataChangesQuery After(MetadataChangeCursor cursor) {
        MetadataChangesQuery query(Start::After);
        query.cursor_ = std::move(cursor);
        return query;
    }

    /** @brief Reads the first page of a current state scan. */
    static MetadataChangesQuery Current() { return MetadataChangesQuery(Start::Current); }

    /** @brief Reads the page of a current state scan after @p token. Keep the scan's groups. */
    static MetadataChangesQuery Current(MetadataCurrentPageToken token) {
        MetadataChangesQuery query(Start::Current);
        query.page_token_ = std::move(token);
        return query;
    }

    /** @brief Returns where the read starts. */
    [[nodiscard]] Start StartMode() const noexcept { return start_; }

    /** @brief Returns the cursor of an After() read. */
    [[nodiscard]] const std::optional<MetadataChangeCursor> &Cursor() const noexcept { return cursor_; }

    /** @brief Returns the page token of a continued Current() read. */
    [[nodiscard]] const std::optional<MetadataCurrentPageToken> &PageToken() const noexcept { return page_token_; }

    /** @brief Returns the requested groups. Empty means every group. */
    [[nodiscard]] const std::vector<MetadataChangeGroup> &Groups() const noexcept { return groups_; }

    /** @brief Returns the inclusive lower bound on record timestamps, in microseconds. */
    [[nodiscard]] std::optional<std::uint64_t> Since() const noexcept { return since_; }

    /** @brief Returns the inclusive upper bound on record timestamps, in microseconds. */
    [[nodiscard]] std::optional<std::uint64_t> Until() const noexcept { return until_; }

    /** @brief Returns the most records or items one page returns. */
    [[nodiscard]] std::uint32_t Limit() const noexcept { return limit_; }

    /**
     * @brief Selects the groups to read.
     *
     * A current state scan must include each selected group's parents, so a
     * mirror can apply the cascades of their deletes.
     * @param groups Requested groups. Empty selects every group.
     * @return Reference to this query.
     */
    MetadataChangesQuery &SetGroups(std::vector<MetadataChangeGroup> groups) {
        groups_ = std::move(groups);
        return *this;
    }

    /**
     * @brief Keeps records with a timestamp at or after @p micros.
     *
     * Time bounds apply to Earliest() and After() reads only.
     * @param micros Microseconds since the Unix epoch.
     * @return Reference to this query.
     */
    MetadataChangesQuery &SetSince(std::uint64_t micros) {
        since_ = micros;
        return *this;
    }

    /**
     * @brief Keeps records with a timestamp at or before @p micros.
     *
     * Time bounds apply to Earliest() and After() reads only.
     * @param micros Microseconds since the Unix epoch.
     * @return Reference to this query.
     */
    MetadataChangesQuery &SetUntil(std::uint64_t micros) {
        until_ = micros;
        return *this;
    }

    /**
     * @brief Sets the most records or items one page returns.
     * @param limit From 1 to kMaxLimit. The default is kDefaultLimit.
     * @return Reference to this query.
     */
    MetadataChangesQuery &SetLimit(std::uint32_t limit) {
        limit_ = limit;
        return *this;
    }

    /**
     * @brief Applies the checks GetMetadataChanges() runs before sending.
     * @throws IggyException with Kind() invalid_command when the limit is
     *         outside 1 to kMaxLimit, Since() is above Until(), a time bound
     *         accompanies Latest() or Current() or lies past what the
     *         platform clock holds, a current state scan misses a parent
     *         group, or the page token was issued for other groups.
     */
    void Validate() const;

    /**
     * @brief Encodes the query as the binary transports send it, without
     *        validating it.
     * @return Request payload without framing.
     * @throws IggyException with Kind() invalid_command for a group this build
     *         does not know or a time bound past what the platform clock holds.
     */
    [[nodiscard]] std::vector<std::uint8_t> ToBytes() const;

  private:
    explicit MetadataChangesQuery(Start start) : start_(start) {}

    [[nodiscard]] ffi::MetadataChangesQuery ToFfi() const;

    friend class IggyBlockingClient;

    Start start_;
    std::optional<MetadataChangeCursor> cursor_;
    std::optional<MetadataCurrentPageToken> page_token_;
    std::vector<MetadataChangeGroup> groups_;
    std::optional<std::uint64_t> since_;
    std::optional<std::uint64_t> until_;
    std::uint32_t limit_{kDefaultLimit};
};

/**
 * @brief A stream after a create or update, and a current state streams item.
 */
class MetadataStreamChange final {
  public:
    /** @brief Returns the numeric stream ID. */
    [[nodiscard]] std::uint32_t StreamId() const noexcept { return stream_id_; }

    /** @brief Returns the op that created the stream. A recreated stream with a reused ID has another. */
    [[nodiscard]] std::uint64_t StreamCreatedOp() const noexcept { return stream_created_op_; }

    /** @brief Returns the creation timestamp in microseconds. */
    [[nodiscard]] std::uint64_t CreatedAt() const noexcept { return created_at_; }

    /** @brief Returns the stream name after the change. */
    [[nodiscard]] const std::string &Name() const noexcept { return name_; }

    /**
     * @brief Returns the public options after the change, as the read routes return them.
     * @return `std::nullopt` when the server holds option state this build
     *         cannot read. Keep the previous values then.
     */
    [[nodiscard]] const std::optional<ResourceOptions> &Options() const noexcept { return options_; }

  private:
    MetadataStreamChange() = default;

    static MetadataStreamChange FromFfi(ffi::MetadataChangeBody &body);

    friend class MetadataChangeRecord;
    friend class MetadataCurrentItem;

    std::uint32_t stream_id_{};
    std::uint64_t stream_created_op_{};
    std::uint64_t created_at_{};
    std::string name_;
    std::optional<ResourceOptions> options_;
};

/**
 * @brief A removed stream.
 */
class MetadataStreamDeleted final {
  public:
    /** @brief Returns the numeric stream ID. */
    [[nodiscard]] std::uint32_t StreamId() const noexcept { return stream_id_; }

    /** @brief Returns the op that created the stream. */
    [[nodiscard]] std::uint64_t StreamCreatedOp() const noexcept { return stream_created_op_; }

    /** @brief Returns the creation timestamp in microseconds. */
    [[nodiscard]] std::uint64_t CreatedAt() const noexcept { return created_at_; }

    /** @brief Returns the stream name. */
    [[nodiscard]] const std::string &Name() const noexcept { return name_; }

    /** @brief Returns the op of a deferred delete's request, absent for an immediate delete. */
    [[nodiscard]] std::optional<std::uint64_t> RequestedOp() const noexcept { return requested_op_; }

  private:
    MetadataStreamDeleted() = default;

    static MetadataStreamDeleted FromFfi(ffi::MetadataChangeBody &body);

    friend class MetadataChangeRecord;

    std::uint32_t stream_id_{};
    std::uint64_t stream_created_op_{};
    std::uint64_t created_at_{};
    std::string name_;
    std::optional<std::uint64_t> requested_op_;
};

/**
 * @brief A topic after a create or update.
 */
class MetadataTopicChange final {
  public:
    /** @brief Returns the numeric stream ID. */
    [[nodiscard]] std::uint32_t StreamId() const noexcept { return stream_id_; }

    /** @brief Returns the op that created the stream. */
    [[nodiscard]] std::uint64_t StreamCreatedOp() const noexcept { return stream_created_op_; }

    /** @brief Returns the numeric topic ID. */
    [[nodiscard]] std::uint32_t TopicId() const noexcept { return topic_id_; }

    /** @brief Returns the op that created the topic. */
    [[nodiscard]] std::uint64_t TopicCreatedOp() const noexcept { return topic_created_op_; }

    /** @brief Returns the creation timestamp in microseconds. */
    [[nodiscard]] std::uint64_t CreatedAt() const noexcept { return created_at_; }

    /** @brief Returns the topic name after the change. */
    [[nodiscard]] const std::string &Name() const noexcept { return name_; }

    /** @brief Returns the partition count after the change. */
    [[nodiscard]] std::uint32_t PartitionsCount() const noexcept { return partitions_count_; }

    /** @brief Returns the public options, `std::nullopt` when this build cannot read them. */
    [[nodiscard]] const std::optional<ResourceOptions> &Options() const noexcept { return options_; }

  private:
    MetadataTopicChange() = default;

    static MetadataTopicChange FromFfi(ffi::MetadataChangeBody &body);

    friend class MetadataChangeRecord;

    std::uint32_t stream_id_{};
    std::uint64_t stream_created_op_{};
    std::uint32_t topic_id_{};
    std::uint64_t topic_created_op_{};
    std::uint64_t created_at_{};
    std::string name_;
    std::uint32_t partitions_count_{};
    std::optional<ResourceOptions> options_;
};

/**
 * @brief A current state topics item. Partition counts travel as partitions items.
 */
class MetadataTopicItem final {
  public:
    /** @brief Returns the numeric stream ID. */
    [[nodiscard]] std::uint32_t StreamId() const noexcept { return stream_id_; }

    /** @brief Returns the op that created the stream. */
    [[nodiscard]] std::uint64_t StreamCreatedOp() const noexcept { return stream_created_op_; }

    /** @brief Returns the numeric topic ID. */
    [[nodiscard]] std::uint32_t TopicId() const noexcept { return topic_id_; }

    /** @brief Returns the op that created the topic. */
    [[nodiscard]] std::uint64_t TopicCreatedOp() const noexcept { return topic_created_op_; }

    /** @brief Returns the creation timestamp in microseconds. */
    [[nodiscard]] std::uint64_t CreatedAt() const noexcept { return created_at_; }

    /** @brief Returns the topic name. */
    [[nodiscard]] const std::string &Name() const noexcept { return name_; }

    /** @brief Returns the public options, `std::nullopt` when this build cannot read them. */
    [[nodiscard]] const std::optional<ResourceOptions> &Options() const noexcept { return options_; }

  private:
    MetadataTopicItem() = default;

    static MetadataTopicItem FromFfi(ffi::MetadataChangeBody &body);

    friend class MetadataCurrentItem;

    std::uint32_t stream_id_{};
    std::uint64_t stream_created_op_{};
    std::uint32_t topic_id_{};
    std::uint64_t topic_created_op_{};
    std::uint64_t created_at_{};
    std::string name_;
    std::optional<ResourceOptions> options_;
};

/**
 * @brief A removed topic.
 */
class MetadataTopicDeleted final {
  public:
    /** @brief Returns the numeric stream ID. */
    [[nodiscard]] std::uint32_t StreamId() const noexcept { return stream_id_; }

    /** @brief Returns the op that created the stream. */
    [[nodiscard]] std::uint64_t StreamCreatedOp() const noexcept { return stream_created_op_; }

    /** @brief Returns the numeric topic ID. */
    [[nodiscard]] std::uint32_t TopicId() const noexcept { return topic_id_; }

    /** @brief Returns the op that created the topic. */
    [[nodiscard]] std::uint64_t TopicCreatedOp() const noexcept { return topic_created_op_; }

    /** @brief Returns the creation timestamp in microseconds. */
    [[nodiscard]] std::uint64_t CreatedAt() const noexcept { return created_at_; }

    /** @brief Returns the topic name. */
    [[nodiscard]] const std::string &Name() const noexcept { return name_; }

    /** @brief Returns the op of a deferred delete's request, absent for an immediate delete. */
    [[nodiscard]] std::optional<std::uint64_t> RequestedOp() const noexcept { return requested_op_; }

  private:
    MetadataTopicDeleted() = default;

    static MetadataTopicDeleted FromFfi(ffi::MetadataChangeBody &body);

    friend class MetadataChangeRecord;

    std::uint32_t stream_id_{};
    std::uint64_t stream_created_op_{};
    std::uint32_t topic_id_{};
    std::uint64_t topic_created_op_{};
    std::uint64_t created_at_{};
    std::string name_;
    std::optional<std::uint64_t> requested_op_;
};

/**
 * @brief A partition count change.
 */
class MetadataPartitionsChanged final {
  public:
    /** @brief Returns the numeric stream ID. */
    [[nodiscard]] std::uint32_t StreamId() const noexcept { return stream_id_; }

    /** @brief Returns the op that created the stream. */
    [[nodiscard]] std::uint64_t StreamCreatedOp() const noexcept { return stream_created_op_; }

    /** @brief Returns the numeric topic ID. */
    [[nodiscard]] std::uint32_t TopicId() const noexcept { return topic_id_; }

    /** @brief Returns the op that created the topic. */
    [[nodiscard]] std::uint64_t TopicCreatedOp() const noexcept { return topic_created_op_; }

    /** @brief Returns the partition count after the change. */
    [[nodiscard]] std::uint32_t PartitionsCount() const noexcept { return partitions_count_; }

    /** @brief Returns the deleted partition IDs in ascending order, empty on create. */
    [[nodiscard]] const std::vector<std::uint32_t> &RemovedPartitionIds() const noexcept {
        return removed_partition_ids_;
    }

    /** @brief Returns the op of a deferred delete's request, absent for an immediate change. */
    [[nodiscard]] std::optional<std::uint64_t> RequestedOp() const noexcept { return requested_op_; }

  private:
    MetadataPartitionsChanged() = default;

    static MetadataPartitionsChanged FromFfi(ffi::MetadataChangeBody &body);

    friend class MetadataChangeRecord;

    std::uint32_t stream_id_{};
    std::uint64_t stream_created_op_{};
    std::uint32_t topic_id_{};
    std::uint64_t topic_created_op_{};
    std::uint32_t partitions_count_{};
    std::vector<std::uint32_t> removed_partition_ids_;
    std::optional<std::uint64_t> requested_op_;
};

/**
 * @brief A current state partitions item.
 */
class MetadataPartitionsItem final {
  public:
    /** @brief Returns the numeric stream ID. */
    [[nodiscard]] std::uint32_t StreamId() const noexcept { return stream_id_; }

    /** @brief Returns the op that created the stream. */
    [[nodiscard]] std::uint64_t StreamCreatedOp() const noexcept { return stream_created_op_; }

    /** @brief Returns the numeric topic ID. */
    [[nodiscard]] std::uint32_t TopicId() const noexcept { return topic_id_; }

    /** @brief Returns the op that created the topic. */
    [[nodiscard]] std::uint64_t TopicCreatedOp() const noexcept { return topic_created_op_; }

    /** @brief Returns the partition count. */
    [[nodiscard]] std::uint32_t PartitionsCount() const noexcept { return partitions_count_; }

  private:
    MetadataPartitionsItem() = default;

    static MetadataPartitionsItem FromFfi(ffi::MetadataChangeBody &body);

    friend class MetadataCurrentItem;

    std::uint32_t stream_id_{};
    std::uint64_t stream_created_op_{};
    std::uint32_t topic_id_{};
    std::uint64_t topic_created_op_{};
    std::uint32_t partitions_count_{};
};

/**
 * @brief A created consumer group with the topic's resulting group count.
 */
class MetadataConsumerGroupCreated final {
  public:
    /** @brief Returns the numeric stream ID. */
    [[nodiscard]] std::uint32_t StreamId() const noexcept { return stream_id_; }

    /** @brief Returns the op that created the stream. */
    [[nodiscard]] std::uint64_t StreamCreatedOp() const noexcept { return stream_created_op_; }

    /** @brief Returns the numeric topic ID. */
    [[nodiscard]] std::uint32_t TopicId() const noexcept { return topic_id_; }

    /** @brief Returns the op that created the topic. */
    [[nodiscard]] std::uint64_t TopicCreatedOp() const noexcept { return topic_created_op_; }

    /** @brief Returns the numeric consumer group ID. */
    [[nodiscard]] std::uint32_t GroupId() const noexcept { return group_id_; }

    /** @brief Returns the consumer group name. */
    [[nodiscard]] const std::string &Name() const noexcept { return name_; }

    /** @brief Returns the topic's consumer group count after the change. */
    [[nodiscard]] std::uint32_t ConsumerGroupsCount() const noexcept { return consumer_groups_count_; }

  private:
    MetadataConsumerGroupCreated() = default;

    static MetadataConsumerGroupCreated FromFfi(ffi::MetadataChangeBody &body);

    friend class MetadataChangeRecord;

    std::uint32_t stream_id_{};
    std::uint64_t stream_created_op_{};
    std::uint32_t topic_id_{};
    std::uint64_t topic_created_op_{};
    std::uint32_t group_id_{};
    std::string name_;
    std::uint32_t consumer_groups_count_{};
};

/**
 * @brief A removed consumer group with the topic's resulting group count.
 */
class MetadataConsumerGroupDeleted final {
  public:
    /** @brief Returns the numeric stream ID. */
    [[nodiscard]] std::uint32_t StreamId() const noexcept { return stream_id_; }

    /** @brief Returns the op that created the stream. */
    [[nodiscard]] std::uint64_t StreamCreatedOp() const noexcept { return stream_created_op_; }

    /** @brief Returns the numeric topic ID. */
    [[nodiscard]] std::uint32_t TopicId() const noexcept { return topic_id_; }

    /** @brief Returns the op that created the topic. */
    [[nodiscard]] std::uint64_t TopicCreatedOp() const noexcept { return topic_created_op_; }

    /** @brief Returns the numeric consumer group ID. */
    [[nodiscard]] std::uint32_t GroupId() const noexcept { return group_id_; }

    /** @brief Returns the consumer group name. */
    [[nodiscard]] const std::string &Name() const noexcept { return name_; }

    /** @brief Returns the topic's consumer group count after the change. */
    [[nodiscard]] std::uint32_t ConsumerGroupsCount() const noexcept { return consumer_groups_count_; }

    /** @brief Returns the op of a deferred delete's request, absent for an immediate delete. */
    [[nodiscard]] std::optional<std::uint64_t> RequestedOp() const noexcept { return requested_op_; }

  private:
    MetadataConsumerGroupDeleted() = default;

    static MetadataConsumerGroupDeleted FromFfi(ffi::MetadataChangeBody &body);

    friend class MetadataChangeRecord;

    std::uint32_t stream_id_{};
    std::uint64_t stream_created_op_{};
    std::uint32_t topic_id_{};
    std::uint64_t topic_created_op_{};
    std::uint32_t group_id_{};
    std::string name_;
    std::uint32_t consumer_groups_count_{};
    std::optional<std::uint64_t> requested_op_;
};

/**
 * @brief A current state consumer groups item.
 */
class MetadataConsumerGroupItem final {
  public:
    /** @brief Returns the numeric stream ID. */
    [[nodiscard]] std::uint32_t StreamId() const noexcept { return stream_id_; }

    /** @brief Returns the op that created the stream. */
    [[nodiscard]] std::uint64_t StreamCreatedOp() const noexcept { return stream_created_op_; }

    /** @brief Returns the numeric topic ID. */
    [[nodiscard]] std::uint32_t TopicId() const noexcept { return topic_id_; }

    /** @brief Returns the op that created the topic. */
    [[nodiscard]] std::uint64_t TopicCreatedOp() const noexcept { return topic_created_op_; }

    /** @brief Returns the numeric consumer group ID. */
    [[nodiscard]] std::uint32_t GroupId() const noexcept { return group_id_; }

    /** @brief Returns the consumer group name. */
    [[nodiscard]] const std::string &Name() const noexcept { return name_; }

  private:
    MetadataConsumerGroupItem() = default;

    static MetadataConsumerGroupItem FromFfi(ffi::MetadataChangeBody &body);

    friend class MetadataCurrentItem;

    std::uint32_t stream_id_{};
    std::uint64_t stream_created_op_{};
    std::uint32_t topic_id_{};
    std::uint64_t topic_created_op_{};
    std::uint32_t group_id_{};
    std::string name_;
};

/**
 * @brief A member that joined a consumer group.
 */
class MetadataMemberJoined final {
  public:
    /** @brief Returns the numeric stream ID. */
    [[nodiscard]] std::uint32_t StreamId() const noexcept { return stream_id_; }

    /** @brief Returns the op that created the stream. */
    [[nodiscard]] std::uint64_t StreamCreatedOp() const noexcept { return stream_created_op_; }

    /** @brief Returns the numeric topic ID. */
    [[nodiscard]] std::uint32_t TopicId() const noexcept { return topic_id_; }

    /** @brief Returns the op that created the topic. */
    [[nodiscard]] std::uint64_t TopicCreatedOp() const noexcept { return topic_created_op_; }

    /** @brief Returns the numeric consumer group ID. */
    [[nodiscard]] std::uint32_t GroupId() const noexcept { return group_id_; }

    /** @brief Returns the member ID within the group. */
    [[nodiscard]] std::uint32_t MemberId() const noexcept { return member_id_; }

    /** @brief Returns the session's client ID. */
    [[nodiscard]] absl::uint128 ClientId() const noexcept { return client_id_; }

    /** @brief Returns the group's member count after the change. */
    [[nodiscard]] std::uint32_t MembersCount() const noexcept { return members_count_; }

    /** @brief Returns the installed partition IDs, normally empty because a handover installs them. */
    [[nodiscard]] const std::vector<std::uint32_t> &PartitionIds() const noexcept { return partition_ids_; }

  private:
    MetadataMemberJoined() = default;

    static MetadataMemberJoined FromFfi(ffi::MetadataChangeBody &body);

    friend class MetadataChangeRecord;

    std::uint32_t stream_id_{};
    std::uint64_t stream_created_op_{};
    std::uint32_t topic_id_{};
    std::uint64_t topic_created_op_{};
    std::uint32_t group_id_{};
    std::uint32_t member_id_{};
    absl::uint128 client_id_{};
    std::uint32_t members_count_{};
    std::vector<std::uint32_t> partition_ids_;
};

/**
 * @brief A member that left a consumer group.
 */
class MetadataMemberLeft final {
  public:
    /** @brief Returns the numeric stream ID. */
    [[nodiscard]] std::uint32_t StreamId() const noexcept { return stream_id_; }

    /** @brief Returns the op that created the stream. */
    [[nodiscard]] std::uint64_t StreamCreatedOp() const noexcept { return stream_created_op_; }

    /** @brief Returns the numeric topic ID. */
    [[nodiscard]] std::uint32_t TopicId() const noexcept { return topic_id_; }

    /** @brief Returns the op that created the topic. */
    [[nodiscard]] std::uint64_t TopicCreatedOp() const noexcept { return topic_created_op_; }

    /** @brief Returns the numeric consumer group ID. */
    [[nodiscard]] std::uint32_t GroupId() const noexcept { return group_id_; }

    /** @brief Returns the member ID within the group. */
    [[nodiscard]] std::uint32_t MemberId() const noexcept { return member_id_; }

    /** @brief Returns the session's client ID. */
    [[nodiscard]] absl::uint128 ClientId() const noexcept { return client_id_; }

    /** @brief Returns the group's member count after the change. */
    [[nodiscard]] std::uint32_t MembersCount() const noexcept { return members_count_; }

    /** @brief Returns why the member was removed. */
    [[nodiscard]] MetadataMemberLeftReason Reason() const noexcept { return reason_; }

  private:
    MetadataMemberLeft() = default;

    static MetadataMemberLeft FromFfi(ffi::MetadataChangeBody &body);

    friend class MetadataChangeRecord;

    std::uint32_t stream_id_{};
    std::uint64_t stream_created_op_{};
    std::uint32_t topic_id_{};
    std::uint64_t topic_created_op_{};
    std::uint32_t group_id_{};
    std::uint32_t member_id_{};
    absl::uint128 client_id_{};
    std::uint32_t members_count_{};
    MetadataMemberLeftReason reason_{MetadataMemberLeftReason::Left};
};

/**
 * @brief A completed partition handover within a consumer group.
 */
class MetadataPartitionHandedOver final {
  public:
    /** @brief Returns the numeric stream ID. */
    [[nodiscard]] std::uint32_t StreamId() const noexcept { return stream_id_; }

    /** @brief Returns the op that created the stream. */
    [[nodiscard]] std::uint64_t StreamCreatedOp() const noexcept { return stream_created_op_; }

    /** @brief Returns the numeric topic ID. */
    [[nodiscard]] std::uint32_t TopicId() const noexcept { return topic_id_; }

    /** @brief Returns the op that created the topic. */
    [[nodiscard]] std::uint64_t TopicCreatedOp() const noexcept { return topic_created_op_; }

    /** @brief Returns the numeric consumer group ID. */
    [[nodiscard]] std::uint32_t GroupId() const noexcept { return group_id_; }

    /** @brief Returns the partition that changed owner. */
    [[nodiscard]] std::uint32_t PartitionId() const noexcept { return partition_id_; }

    /** @brief Returns the new owner, absent when the last member left. */
    [[nodiscard]] std::optional<std::uint32_t> MemberId() const noexcept { return member_id_; }

  private:
    MetadataPartitionHandedOver() = default;

    static MetadataPartitionHandedOver FromFfi(ffi::MetadataChangeBody &body);

    friend class MetadataChangeRecord;

    std::uint32_t stream_id_{};
    std::uint64_t stream_created_op_{};
    std::uint32_t topic_id_{};
    std::uint64_t topic_created_op_{};
    std::uint32_t group_id_{};
    std::uint32_t partition_id_{};
    std::optional<std::uint32_t> member_id_;
};

/**
 * @brief A current state consumer group members item.
 */
class MetadataMemberItem final {
  public:
    /** @brief Returns the numeric stream ID. */
    [[nodiscard]] std::uint32_t StreamId() const noexcept { return stream_id_; }

    /** @brief Returns the op that created the stream. */
    [[nodiscard]] std::uint64_t StreamCreatedOp() const noexcept { return stream_created_op_; }

    /** @brief Returns the numeric topic ID. */
    [[nodiscard]] std::uint32_t TopicId() const noexcept { return topic_id_; }

    /** @brief Returns the op that created the topic. */
    [[nodiscard]] std::uint64_t TopicCreatedOp() const noexcept { return topic_created_op_; }

    /** @brief Returns the numeric consumer group ID. */
    [[nodiscard]] std::uint32_t GroupId() const noexcept { return group_id_; }

    /** @brief Returns the member ID within the group. */
    [[nodiscard]] std::uint32_t MemberId() const noexcept { return member_id_; }

    /** @brief Returns the session's client ID. */
    [[nodiscard]] absl::uint128 ClientId() const noexcept { return client_id_; }

    /** @brief Returns the installed partition IDs in ascending order. */
    [[nodiscard]] const std::vector<std::uint32_t> &PartitionIds() const noexcept { return partition_ids_; }

  private:
    MetadataMemberItem() = default;

    static MetadataMemberItem FromFfi(ffi::MetadataChangeBody &body);

    friend class MetadataCurrentItem;

    std::uint32_t stream_id_{};
    std::uint64_t stream_created_op_{};
    std::uint32_t topic_id_{};
    std::uint64_t topic_created_op_{};
    std::uint32_t group_id_{};
    std::uint32_t member_id_{};
    absl::uint128 client_id_{};
    std::vector<std::uint32_t> partition_ids_;
};

/**
 * @brief A user after a create or update, and a current state users item.
 */
class MetadataUserChange final {
  public:
    /** @brief Returns the numeric user ID. */
    [[nodiscard]] std::uint32_t UserId() const noexcept { return user_id_; }

    /** @brief Returns the creation timestamp in microseconds. A recreated user with a reused ID has another. */
    [[nodiscard]] std::uint64_t UserCreatedAt() const noexcept { return user_created_at_; }

    /** @brief Returns the username after the change. */
    [[nodiscard]] const std::string &Username() const noexcept { return username_; }

    /** @brief Returns the user status after the change. */
    [[nodiscard]] UserStatus Status() const noexcept { return status_; }

    /** @brief Returns the complete public permission set, empty when the user has none. */
    [[nodiscard]] const std::optional<::iggy::Permissions> &Permissions() const noexcept { return permissions_; }

    /** @brief Returns the public options, `std::nullopt` when this build cannot read them. */
    [[nodiscard]] const std::optional<ResourceOptions> &Options() const noexcept { return options_; }

  private:
    MetadataUserChange() = default;

    static MetadataUserChange FromFfi(ffi::MetadataChangeBody &body);

    friend class MetadataChangeRecord;
    friend class MetadataCurrentItem;

    std::uint32_t user_id_{};
    std::uint64_t user_created_at_{};
    std::string username_;
    UserStatus status_{UserStatus::Active};
    std::optional<::iggy::Permissions> permissions_;
    std::optional<ResourceOptions> options_;
};

/**
 * @brief A deleted user, or one whose password changed.
 */
class MetadataUserIdentity final {
  public:
    /** @brief Returns the numeric user ID. */
    [[nodiscard]] std::uint32_t UserId() const noexcept { return user_id_; }

    /** @brief Returns the creation timestamp in microseconds. */
    [[nodiscard]] std::uint64_t UserCreatedAt() const noexcept { return user_created_at_; }

    /** @brief Returns the username. */
    [[nodiscard]] const std::string &Username() const noexcept { return username_; }

  private:
    MetadataUserIdentity() = default;

    static MetadataUserIdentity FromFfi(ffi::MetadataChangeBody &body);

    friend class MetadataChangeRecord;

    std::uint32_t user_id_{};
    std::uint64_t user_created_at_{};
    std::string username_;
};

/**
 * @brief A user's public permission set after a change.
 */
class MetadataUserPermissionsUpdated final {
  public:
    /** @brief Returns the numeric user ID. */
    [[nodiscard]] std::uint32_t UserId() const noexcept { return user_id_; }

    /** @brief Returns the creation timestamp in microseconds. */
    [[nodiscard]] std::uint64_t UserCreatedAt() const noexcept { return user_created_at_; }

    /** @brief Returns the username. */
    [[nodiscard]] const std::string &Username() const noexcept { return username_; }

    /** @brief Returns the complete permission set after the change, empty when the user has none. */
    [[nodiscard]] const std::optional<::iggy::Permissions> &Permissions() const noexcept { return permissions_; }

    /** @brief Returns why the set changed. */
    [[nodiscard]] MetadataPermissionsUpdatedReason Reason() const noexcept { return reason_; }

  private:
    MetadataUserPermissionsUpdated() = default;

    static MetadataUserPermissionsUpdated FromFfi(ffi::MetadataChangeBody &body);

    friend class MetadataChangeRecord;

    std::uint32_t user_id_{};
    std::uint64_t user_created_at_{};
    std::string username_;
    std::optional<::iggy::Permissions> permissions_;
    MetadataPermissionsUpdatedReason reason_{MetadataPermissionsUpdatedReason::Updated};
};

/**
 * @brief A created personal access token, and a current state personal access tokens item.
 */
class MetadataTokenChange final {
  public:
    /** @brief Returns the owner's numeric user ID. */
    [[nodiscard]] std::uint32_t UserId() const noexcept { return user_id_; }

    /** @brief Returns the owner's creation timestamp in microseconds. */
    [[nodiscard]] std::uint64_t UserCreatedAt() const noexcept { return user_created_at_; }

    /** @brief Returns the token name. */
    [[nodiscard]] const std::string &Name() const noexcept { return name_; }

    /** @brief Returns the expiry in microseconds, absent for a token that never expires. */
    [[nodiscard]] std::optional<std::uint64_t> Expiry() const noexcept { return expiry_; }

  private:
    MetadataTokenChange() = default;

    static MetadataTokenChange FromFfi(ffi::MetadataChangeBody &body);

    friend class MetadataChangeRecord;
    friend class MetadataCurrentItem;

    std::uint32_t user_id_{};
    std::uint64_t user_created_at_{};
    std::string name_;
    std::optional<std::uint64_t> expiry_;
};

/**
 * @brief A removed personal access token.
 */
class MetadataTokenDeleted final {
  public:
    /** @brief Returns the owner's numeric user ID. */
    [[nodiscard]] std::uint32_t UserId() const noexcept { return user_id_; }

    /** @brief Returns the owner's creation timestamp in microseconds. */
    [[nodiscard]] std::uint64_t UserCreatedAt() const noexcept { return user_created_at_; }

    /** @brief Returns the token name. */
    [[nodiscard]] const std::string &Name() const noexcept { return name_; }

    /** @brief Returns why the token was removed. */
    [[nodiscard]] MetadataTokenDeletedReason Reason() const noexcept { return reason_; }

  private:
    MetadataTokenDeleted() = default;

    static MetadataTokenDeleted FromFfi(ffi::MetadataChangeBody &body);

    friend class MetadataChangeRecord;

    std::uint32_t user_id_{};
    std::uint64_t user_created_at_{};
    std::string name_;
    MetadataTokenDeletedReason reason_{MetadataTokenDeletedReason::Deleted};
};

/**
 * @brief A registered session, and a current state sessions item.
 */
class MetadataSession final {
  public:
    /** @brief Returns the session user's numeric ID. */
    [[nodiscard]] std::uint32_t UserId() const noexcept { return user_id_; }

    /** @brief Returns the session user's creation timestamp in microseconds. */
    [[nodiscard]] std::uint64_t UserCreatedAt() const noexcept { return user_created_at_; }

    /** @brief Returns the session's client ID. */
    [[nodiscard]] absl::uint128 ClientId() const noexcept { return client_id_; }

    /** @brief Returns the session epoch. */
    [[nodiscard]] std::uint64_t Session() const noexcept { return session_; }

  private:
    MetadataSession() = default;

    static MetadataSession FromFfi(ffi::MetadataChangeBody &body);

    friend class MetadataChangeRecord;
    friend class MetadataCurrentItem;

    std::uint32_t user_id_{};
    std::uint64_t user_created_at_{};
    absl::uint128 client_id_{};
    std::uint64_t session_{};
};

/**
 * @brief A closed session.
 */
class MetadataSessionClosed final {
  public:
    /** @brief Returns the session user's numeric ID. */
    [[nodiscard]] std::uint32_t UserId() const noexcept { return user_id_; }

    /** @brief Returns the session user's creation timestamp in microseconds. */
    [[nodiscard]] std::uint64_t UserCreatedAt() const noexcept { return user_created_at_; }

    /** @brief Returns the session's client ID. */
    [[nodiscard]] absl::uint128 ClientId() const noexcept { return client_id_; }

    /** @brief Returns the session epoch. */
    [[nodiscard]] std::uint64_t Session() const noexcept { return session_; }

    /** @brief Returns why the session was closed. */
    [[nodiscard]] MetadataSessionClosedReason Reason() const noexcept { return reason_; }

  private:
    MetadataSessionClosed() = default;

    static MetadataSessionClosed FromFfi(ffi::MetadataChangeBody &body);

    friend class MetadataChangeRecord;

    std::uint32_t user_id_{};
    std::uint64_t user_created_at_{};
    absl::uint128 client_id_{};
    std::uint64_t session_{};
    MetadataSessionClosedReason reason_{MetadataSessionClosedReason::Logout};
};

/**
 * @brief A binary record of a group or kind this build does not know, kept
 *        with its codes and raw body.
 */
class MetadataUnknownChange final {
  public:
    /** @brief Returns the group's wire code. */
    [[nodiscard]] std::uint8_t GroupCode() const noexcept { return group_code_; }

    /** @brief Returns the kind's wire code. */
    [[nodiscard]] std::uint8_t KindCode() const noexcept { return kind_code_; }

    /** @brief Returns the raw record body. */
    [[nodiscard]] const std::vector<std::uint8_t> &Body() const noexcept { return body_; }

  private:
    MetadataUnknownChange() = default;

    friend class MetadataChangeRecord;

    std::uint8_t group_code_{};
    std::uint8_t kind_code_{};
    std::vector<std::uint8_t> body_;
};

/**
 * @brief A JSON record of a group or kind this build does not know, kept whole.
 */
class MetadataUnknownJsonChange final {
  public:
    /** @brief Returns the group name the server sent. */
    [[nodiscard]] const std::string &Group() const noexcept { return group_; }

    /** @brief Returns the kind name the server sent. */
    [[nodiscard]] const std::string &Kind() const noexcept { return kind_; }

    /** @brief Returns the whole record object as JSON text. */
    [[nodiscard]] const std::string &Json() const noexcept { return json_; }

  private:
    MetadataUnknownJsonChange() = default;

    friend class MetadataChangeRecord;

    std::string group_;
    std::string kind_;
    std::string json_;
};

/**
 * @brief A binary current state item of a group this build does not know.
 */
class MetadataUnknownItem final {
  public:
    /** @brief Returns the group's wire code. */
    [[nodiscard]] std::uint8_t GroupCode() const noexcept { return group_code_; }

    /** @brief Returns the raw item body. */
    [[nodiscard]] const std::vector<std::uint8_t> &Body() const noexcept { return body_; }

  private:
    MetadataUnknownItem() = default;

    friend class MetadataCurrentItem;

    std::uint8_t group_code_{};
    std::vector<std::uint8_t> body_;
};

/**
 * @brief A JSON current state item of a group this build does not know, kept whole.
 */
class MetadataUnknownJsonItem final {
  public:
    /** @brief Returns the group name the server sent. */
    [[nodiscard]] const std::string &Group() const noexcept { return group_; }

    /** @brief Returns the whole item object as JSON text. */
    [[nodiscard]] const std::string &Json() const noexcept { return json_; }

  private:
    MetadataUnknownJsonItem() = default;

    friend class MetadataCurrentItem;

    std::string group_;
    std::string json_;
};

/**
 * @brief One metadata change record: the committed operation that produced
 *        it, its position within that operation, and what is true after it.
 *
 * Change() holds the typed body. Kind() tells apart kinds that share a body
 * type, such as stream_created and stream_updated.
 */
class MetadataChangeRecord final {
  public:
    /** @brief The typed body of a record. */
    using Body = std::variant<MetadataStreamChange,
                              MetadataStreamDeleted,
                              MetadataTopicChange,
                              MetadataTopicDeleted,
                              MetadataPartitionsChanged,
                              MetadataConsumerGroupCreated,
                              MetadataConsumerGroupDeleted,
                              MetadataMemberJoined,
                              MetadataMemberLeft,
                              MetadataPartitionHandedOver,
                              MetadataUserChange,
                              MetadataUserIdentity,
                              MetadataUserPermissionsUpdated,
                              MetadataTokenChange,
                              MetadataTokenDeleted,
                              MetadataSession,
                              MetadataSessionClosed,
                              MetadataUnknownChange,
                              MetadataUnknownJsonChange>;

    /**
     * @brief Decodes one record envelope as a binary response carries it.
     * @param bytes Record envelope and body.
     * @return Decoded record. A group or kind this build does not know is
     *         kept as MetadataUnknownChange.
     * @throws IggyException with Kind() invalid_format when @p bytes are malformed.
     */
    static MetadataChangeRecord FromBytes(const std::vector<std::uint8_t> &bytes);

    /** @brief Returns the metadata operation that produced the record. */
    [[nodiscard]] std::uint64_t Op() const noexcept { return op_; }

    /** @brief Returns the record's position within Op(). */
    [[nodiscard]] std::uint32_t Ordinal() const noexcept { return ordinal_; }

    /** @brief Returns the prepare checksum of Op(). */
    [[nodiscard]] absl::uint128 Checksum() const noexcept { return checksum_; }

    /** @brief Returns the prepare timestamp of Op() in microseconds. */
    [[nodiscard]] std::uint64_t Timestamp() const noexcept { return timestamp_; }

    /** @brief Returns the acting user, absent for server actions. */
    [[nodiscard]] std::optional<std::uint32_t> ActorUserId() const noexcept { return actor_user_id_; }

    /** @brief Returns the kind, absent for a record this build does not know. */
    [[nodiscard]] std::optional<MetadataChangeKind> Kind() const noexcept { return kind_; }

    /** @brief Returns the group, absent for a record this build does not know. */
    [[nodiscard]] std::optional<MetadataChangeGroup> Group() const noexcept { return group_; }

    /** @brief Returns the typed body. */
    [[nodiscard]] const Body &Change() const noexcept { return change_; }

  private:
    MetadataChangeRecord(std::uint64_t op,
                         std::uint32_t ordinal,
                         absl::uint128 checksum,
                         std::uint64_t timestamp,
                         std::optional<std::uint32_t> actor_user_id,
                         std::optional<MetadataChangeKind> kind,
                         std::optional<MetadataChangeGroup> group,
                         Body change)
        : op_(op),
          ordinal_(ordinal),
          checksum_(checksum),
          timestamp_(timestamp),
          actor_user_id_(actor_user_id),
          kind_(kind),
          group_(group),
          change_(std::move(change)) {}

    static MetadataChangeRecord FromFfi(ffi::MetadataChangeRecord record);
    static Body BodyFromFfi(MetadataChangeKind kind, ffi::MetadataChangeBody &body);

    friend class MetadataChanges;

    std::uint64_t op_;
    std::uint32_t ordinal_;
    absl::uint128 checksum_;
    std::uint64_t timestamp_;
    std::optional<std::uint32_t> actor_user_id_;
    std::optional<MetadataChangeKind> kind_;
    std::optional<MetadataChangeGroup> group_;
    Body change_;
};

/**
 * @brief One current state item: a resource or session as it is now.
 */
class MetadataCurrentItem final {
  public:
    /** @brief The typed body of an item. Each group has its own type. */
    using Body = std::variant<MetadataStreamChange,
                              MetadataTopicItem,
                              MetadataPartitionsItem,
                              MetadataConsumerGroupItem,
                              MetadataMemberItem,
                              MetadataUserChange,
                              MetadataTokenChange,
                              MetadataSession,
                              MetadataUnknownItem,
                              MetadataUnknownJsonItem>;

    /**
     * @brief Decodes one item as a binary response carries it.
     * @param bytes Item envelope and body.
     * @return Decoded item. A group this build does not know is kept as
     *         MetadataUnknownItem.
     * @throws IggyException with Kind() invalid_format when @p bytes are malformed.
     */
    static MetadataCurrentItem FromBytes(const std::vector<std::uint8_t> &bytes);

    /** @brief Returns the group, absent for an item this build does not know. */
    [[nodiscard]] std::optional<MetadataChangeGroup> Group() const noexcept { return group_; }

    /** @brief Returns the typed body. */
    [[nodiscard]] const Body &Value() const noexcept { return value_; }

  private:
    MetadataCurrentItem(std::optional<MetadataChangeGroup> group, Body value)
        : group_(group), value_(std::move(value)) {}

    static MetadataCurrentItem FromFfi(ffi::MetadataCurrentItem item);
    static Body BodyFromFfi(MetadataChangeGroup group, ffi::MetadataChangeBody &body);

    friend class MetadataChanges;

    std::optional<MetadataChangeGroup> group_;
    Body value_;
};

/**
 * @brief One page of the metadata change log, or of the current state.
 *
 * IggyBlockingClient::GetMetadataChanges() returns this value. On
 * MetadataChangeStatus::Ok keep Next() and pass it to the following read. On
 * Behind retry later, on Expired or Reset rebuild from the current state.
 */
class MetadataChanges final {
  public:
    /**
     * @brief Decodes a response payload as the binary transports carry it.
     * @param payload Response payload without framing.
     * @return Decoded page.
     * @throws IggyException with Kind() invalid_format when @p payload is malformed.
     */
    static MetadataChanges FromBytes(const std::vector<std::uint8_t> &payload);

    /** @brief Returns the outcome of the query. */
    [[nodiscard]] MetadataChangeStatus Status() const noexcept { return status_; }

    /** @brief Returns whether the page carries records or current state items. */
    [[nodiscard]] MetadataChangePhase Phase() const noexcept { return phase_; }

    /** @brief Returns the node's log ID, absent before it applied op 1. */
    [[nodiscard]] std::optional<absl::uint128> LogId() const noexcept { return log_id_; }

    /** @brief Returns the lowest whole operation from which the requested groups are complete. */
    [[nodiscard]] std::uint64_t OldestOp() const noexcept { return oldest_op_; }

    /**
     * @brief Returns the timestamp above which the requested groups are complete.
     * @return Microseconds, zero when nothing was evicted.
     */
    [[nodiscard]] std::uint64_t RetainedSince() const noexcept { return retained_since_; }

    /** @brief Returns the highest metadata operation the node applied. */
    [[nodiscard]] std::uint64_t HeadOp() const noexcept { return head_op_; }

    /**
     * @brief Returns the cursor to send back.
     * @return Present on MetadataChangeStatus::Ok, echoed on Behind, absent on
     *         Expired and Reset. The last current state page carries the
     *         anchor to follow the change log from.
     */
    [[nodiscard]] const std::optional<MetadataChangeCursor> &Next() const noexcept { return next_; }

    /** @brief Returns whether more records remain after Next(), or another state page exists. */
    [[nodiscard]] bool HasMore() const noexcept { return has_more_; }

    /** @brief Returns the change records of a changes page. */
    [[nodiscard]] const std::vector<MetadataChangeRecord> &Records() const noexcept { return records_; }

    /** @brief Returns the items of a current state page. */
    [[nodiscard]] const std::vector<MetadataCurrentItem> &Items() const noexcept { return items_; }

    /** @brief Returns the continuation of a current state scan, absent once it is complete. */
    [[nodiscard]] const std::optional<MetadataCurrentPageToken> &CurrentPageToken() const noexcept {
        return current_page_token_;
    }

  private:
    MetadataChanges() = default;

    static MetadataChanges FromFfi(ffi::MetadataChanges changes);

    friend class IggyBlockingClient;

    MetadataChangeStatus status_{MetadataChangeStatus::Ok};
    MetadataChangePhase phase_{MetadataChangePhase::Changes};
    std::optional<absl::uint128> log_id_;
    std::uint64_t oldest_op_{};
    std::uint64_t retained_since_{};
    std::uint64_t head_op_{};
    std::optional<MetadataChangeCursor> next_;
    bool has_more_{};
    std::vector<MetadataChangeRecord> records_;
    std::vector<MetadataCurrentItem> items_;
    std::optional<MetadataCurrentPageToken> current_page_token_;
};

/** @brief The order of a list page. The values are the wire codes. */
enum class PageOrder : std::uint8_t {
    Id      = 0,  ///< By numeric ID.
    Created = 1,  ///< By creation. Entries with one creation time keep the order of their IDs.
};

/**
 * @brief One page request of a list.
 *
 * A new query reads the first page of up to kDefaultLimit entries in
 * ascending ID order. To read the next page, pass the Next() of the page to
 * SetCursor() and keep the other settings.
 *
 * GetPartitionsPage() takes this query. The lists of named entities take a
 * NamedPageQuery, which holds this query and adds a name filter.
 *
 * The page methods of IggyBlockingClient refuse a query with Kind()
 * invalid_command before anything is sent when the limit is outside 1 to
 * kMaxLimit or the cursor is not a text that Next() can return. Over TCP,
 * QUIC, and WebSocket the server refuses with invalid_command a cursor of
 * another order. HTTP reports this refusal as http_response_error (300).
 */
class PageQuery final {
  public:
    static constexpr std::uint32_t kDefaultLimit = 100;
    static constexpr std::uint32_t kMaxLimit     = 1000;

    /** @brief Returns the order of the entries. */
    [[nodiscard]] PageOrder Order() const noexcept { return order_; }

    /** @brief Returns whether the entries come in descending order. */
    [[nodiscard]] bool Descending() const noexcept { return descending_; }

    /** @brief Returns the most entries one page returns. */
    [[nodiscard]] std::uint32_t Limit() const noexcept { return limit_; }

    /** @brief Returns the cursor text of the page to read, absent for the first page. */
    [[nodiscard]] const std::optional<std::string> &Cursor() const noexcept { return cursor_; }

    /**
     * @brief Sets the order of the entries.
     * @param order The default is PageOrder::Id.
     * @return Reference to this query.
     */
    PageQuery &SetOrder(PageOrder order) {
        order_ = order;
        return *this;
    }

    /**
     * @brief Sets the direction of the order.
     * @param descending The default is false, ascending.
     * @return Reference to this query.
     */
    PageQuery &SetDescending(bool descending) {
        descending_ = descending;
        return *this;
    }

    /**
     * @brief Sets the most entries one page returns.
     * @param limit From 1 to kMaxLimit. The default is kDefaultLimit.
     * @return Reference to this query.
     */
    PageQuery &SetLimit(std::uint32_t limit) {
        limit_ = limit;
        return *this;
    }

    /**
     * @brief Sets the page to read.
     * @param cursor The Next() text of the previous page, unchanged. It is
     *        valid only with the order, direction, name filter, and parent of
     *        the query that returned it.
     * @return Reference to this query.
     */
    PageQuery &SetCursor(std::string cursor) {
        cursor_ = std::move(cursor);
        return *this;
    }

  private:
    [[nodiscard]] ffi::PageQuery ToFfi() const;

    friend class IggyBlockingClient;
    friend class NamedPageQuery;

    PageOrder order_{PageOrder::Id};
    bool descending_{};
    std::uint32_t limit_{kDefaultLimit};
    std::optional<std::string> cursor_;
};

/**
 * @brief One page request of a list of named entities: streams, topics,
 * consumer groups, and users.
 *
 * It holds a PageQuery and adds a name filter. To read the next page, pass
 * the Next() of the page to Page().SetCursor() and keep the other settings.
 *
 * The page methods of IggyBlockingClient refuse it with Kind()
 * invalid_command before anything is sent when they refuse its PageQuery,
 * or when the name is empty, longer than 255 bytes, or not UTF-8.
 */
class NamedPageQuery final {
  public:
    NamedPageQuery() = default;

    /** @brief Builds a query of the page that @p page describes, with no name filter. */
    explicit NamedPageQuery(PageQuery page) : page_(std::move(page)) {}

    /** @brief Returns the order, direction, limit, and cursor of the page. */
    [[nodiscard]] const PageQuery &Page() const noexcept { return page_; }

    /** @brief Returns the page settings to change, such as the cursor of the next page. */
    [[nodiscard]] PageQuery &Page() noexcept { return page_; }

    /** @brief Returns the text that the name of each entry holds, absent for no filter. */
    [[nodiscard]] const std::optional<std::string> &Name() const noexcept { return name_; }

    /**
     * @brief Keeps only the entries whose name holds @p name, case-sensitive.
     * @param name UTF-8 text of 1 to 255 bytes.
     * @return Reference to this query.
     */
    NamedPageQuery &SetName(std::string name) {
        name_ = std::move(name);
        return *this;
    }

  private:
    [[nodiscard]] ffi::NamedPageQuery ToFfi() const;

    friend class IggyBlockingClient;

    PageQuery page_;
    std::optional<std::string> name_;
};

/**
 * @brief One page of stream summaries.
 *
 * IggyBlockingClient::GetStreamsPage() returns this value. A page can be
 * short or empty and still have a Next().
 */
class StreamsPage final {
  public:
    /** @brief Returns the streams of the page. */
    [[nodiscard]] const std::vector<Stream> &Items() const noexcept { return items_; }

    /** @brief Returns the cursor text of the next page, absent on the last page. */
    [[nodiscard]] const std::optional<std::string> &Next() const noexcept { return next_; }

  private:
    StreamsPage() = default;

    static StreamsPage FromFfi(ffi::StreamsPage page);

    friend class IggyBlockingClient;

    std::vector<Stream> items_;
    std::optional<std::string> next_;
};

/** @brief One page of topic summaries. See StreamsPage. */
class TopicsPage final {
  public:
    /** @brief Returns the topics of the page. */
    [[nodiscard]] const std::vector<Topic> &Items() const noexcept { return items_; }

    /** @brief Returns the cursor text of the next page, absent on the last page. */
    [[nodiscard]] const std::optional<std::string> &Next() const noexcept { return next_; }

  private:
    TopicsPage() = default;

    static TopicsPage FromFfi(ffi::TopicsPage page);

    friend class IggyBlockingClient;

    std::vector<Topic> items_;
    std::optional<std::string> next_;
};

/** @brief One page of partition summaries. See StreamsPage. */
class PartitionsPage final {
  public:
    /** @brief Returns the partitions of the page. */
    [[nodiscard]] const std::vector<Partition> &Items() const noexcept { return items_; }

    /** @brief Returns the cursor text of the next page, absent on the last page. */
    [[nodiscard]] const std::optional<std::string> &Next() const noexcept { return next_; }

  private:
    PartitionsPage() = default;

    static PartitionsPage FromFfi(ffi::PartitionsPage page);

    friend class IggyBlockingClient;

    std::vector<Partition> items_;
    std::optional<std::string> next_;
};

/** @brief One page of consumer group summaries. See StreamsPage. */
class ConsumerGroupsPage final {
  public:
    /** @brief Returns the consumer groups of the page. */
    [[nodiscard]] const std::vector<ConsumerGroup> &Items() const noexcept { return items_; }

    /** @brief Returns the cursor text of the next page, absent on the last page. */
    [[nodiscard]] const std::optional<std::string> &Next() const noexcept { return next_; }

  private:
    ConsumerGroupsPage() = default;

    static ConsumerGroupsPage FromFfi(ffi::ConsumerGroupsPage page);

    friend class IggyBlockingClient;

    std::vector<ConsumerGroup> items_;
    std::optional<std::string> next_;
};

/** @brief One page of user summaries. See StreamsPage. */
class UsersPage final {
  public:
    /** @brief Returns the users of the page. */
    [[nodiscard]] const std::vector<UserInfo> &Items() const noexcept { return items_; }

    /** @brief Returns the cursor text of the next page, absent on the last page. */
    [[nodiscard]] const std::optional<std::string> &Next() const noexcept { return next_; }

  private:
    UsersPage() = default;

    static UsersPage FromFfi(ffi::UsersPage page);

    friend class IggyBlockingClient;

    std::vector<UserInfo> items_;
    std::optional<std::string> next_;
};

/**
 * @brief Starting position for polling messages.
 *
 * @note The strategy kind and value are passed across the Rust FFI as a pair.
 *       The Rust client rejects unsupported kinds.
 */
class PollingStrategy final {
  public:
    /**
     * @brief Starts polling at a message offset.
     * @param value Message offset.
     * @return Offset-based polling strategy.
     */
    static PollingStrategy Offset(std::uint64_t value) { return PollingStrategy("offset", value); }

    /**
     * @brief Starts polling at a timestamp.
     * @param value Timestamp value expected by the Iggy protocol.
     * @return Timestamp-based polling strategy.
     */
    static PollingStrategy Timestamp(std::uint64_t value) { return PollingStrategy("timestamp", value); }

    /** @brief Starts polling with the first message in the partition. */
    static PollingStrategy First() { return PollingStrategy("first", 0); }

    /** @brief Starts polling with the last available message in the partition. */
    static PollingStrategy Last() { return PollingStrategy("last", 0); }

    /**
     * @brief Returns a strategy that starts after the stored consumer offset.
     * @note Typically used with automatic offset commits enabled.
     */
    static PollingStrategy Next() { return PollingStrategy("next", 0); }

    /**
     * @brief Returns the polling strategy kind.
     * @return One of offset, timestamp, first, last, or next.
     */
    [[nodiscard]] std::string_view Kind() const { return polling_strategy_kind_; }

    /**
     * @brief Returns the value associated with the polling strategy.
     * @return Offset or timestamp for parameterized strategies; otherwise zero.
     */
    [[nodiscard]] std::uint64_t Value() const { return polling_strategy_value_; }

  private:
    explicit PollingStrategy(std::string kind, std::uint64_t value)
        : polling_strategy_kind_(std::move(kind)), polling_strategy_value_(value) {}

    std::string polling_strategy_kind_;
    std::uint64_t polling_strategy_value_;
};

/**
 * @brief Selects the destination partition for a batch of messages.
 *
 * Balanced() distributes batches across the topic's partitions. PartitionId()
 * selects one partition explicitly. MessagesKey() hashes the supplied bytes
 * modulo the topic's partition count, so changing that count can change the
 * destination for a key.
 *
 * The selected strategy applies to the entire SendMessages() call. Validation
 * is deferred until the batch is sent. In particular, a message key must
 * contain between 1 and 255 bytes.
 */
class Partitioning final {
  public:
    /**
     * @brief Selects partitions using the client's balanced strategy.
     * @return Balanced partitioning with no value payload.
     */
    static Partitioning Balanced() { return Partitioning("balanced", {}); }

    /**
     * @brief Selects a partition by numeric ID.
     * @param partition_id Destination partition ID.
     * @return Explicit partitioning whose value is the ID encoded as four
     *         little-endian bytes.
     */
    static Partitioning PartitionId(std::uint32_t partition_id) {
        constexpr std::size_t kPartitionIdBytes = 4;
        constexpr std::uint32_t kBitsPerByte    = 8;
        std::vector<std::uint8_t> partitioning_value(kPartitionIdBytes);
        for (std::size_t index = 0; index < partitioning_value.size(); ++index) {
            partitioning_value[index] = static_cast<std::uint8_t>(partition_id >> (index * kBitsPerByte));
        }
        return Partitioning("partition_id", std::move(partitioning_value));
    }

    /**
     * @brief Selects a partition by hashing a message key.
     * @param key Binary key used to select the destination partition.
     * @return Key-based partitioning owning @p key.
     * @note The key length is validated by SendMessages() and must be between
     *       1 and 255 bytes.
     */
    static Partitioning MessagesKey(std::vector<std::uint8_t> key) {
        return Partitioning("messages_key", std::move(key));
    }

    /**
     * @brief Returns the partitioning strategy name.
     * @return `balanced`, `partition_id`, or `messages_key`.
     * @note The view remains valid while this strategy remains alive and unchanged.
     */
    [[nodiscard]] std::string_view Kind() const & noexcept { return partitioning_kind_; }

    [[nodiscard]] std::string Kind() && noexcept { return std::move(partitioning_kind_); }

    /**
     * @brief Returns the strategy's encoded value.
     * @return Empty bytes for balanced partitioning, four little-endian bytes
     *         for an explicit partition ID, or the message key bytes.
     * @note The reference remains valid while this strategy remains alive and unchanged.
     */
    [[nodiscard]] const std::vector<std::uint8_t> &Value() const & noexcept { return partitioning_value_; }

    [[nodiscard]] std::vector<std::uint8_t> Value() && noexcept { return std::move(partitioning_value_); }

  private:
    explicit Partitioning(std::string kind, std::vector<std::uint8_t> value)
        : partitioning_kind_(std::move(kind)), partitioning_value_(std::move(value)) {}

    std::string partitioning_kind_;
    std::vector<std::uint8_t> partitioning_value_;
};

/**
 * @brief Commit information for one partition written by SendMessages().
 *
 * BaseOffset() identifies where the first message from the committed batch
 * landed in this partition. Sending is at least once, so a retry may have
 * committed the same batch at an earlier offset. The confirmation therefore
 * does not establish uniqueness. It reports quorum commit; recoverable
 * stable-storage durability depends on the topic's durability policy.
 */
class SendMessagesConfirmation final {
  public:
    /**
     * @brief Returns the numeric stream ID resolved by the server.
     * @return Stream ID containing the committed batch.
     */
    [[nodiscard]] std::uint32_t StreamId() const noexcept { return stream_id_; }

    /**
     * @brief Returns the numeric topic ID resolved by the server.
     * @return Topic ID containing the committed batch.
     */
    [[nodiscard]] std::uint32_t TopicId() const noexcept { return topic_id_; }

    /**
     * @brief Returns the partition that received the batch.
     * @return Numeric partition ID.
     */
    [[nodiscard]] std::uint32_t PartitionId() const noexcept { return partition_id_; }

    /**
     * @brief Returns the offset assigned to the batch's first message.
     * @return First committed message offset in this partition.
     */
    [[nodiscard]] std::uint64_t BaseOffset() const noexcept { return base_offset_; }

  private:
    SendMessagesConfirmation(std::uint32_t stream_id,
                             std::uint32_t topic_id,
                             std::uint32_t partition_id,
                             std::uint64_t base_offset)
        : stream_id_(stream_id), topic_id_(topic_id), partition_id_(partition_id), base_offset_(base_offset) {}

    static SendMessagesConfirmation FromFfi(ffi::SendMessagesConfirmation confirmation);

    friend class SendMessagesResponse;

    std::uint32_t stream_id_;
    std::uint32_t topic_id_;
    std::uint32_t partition_id_;
    std::uint64_t base_offset_;
};

/**
 * @brief Result of a successful SendMessages() operation.
 *
 * Confirmations are returned per partition. The collection may be empty when
 * the server reports no offsets. An empty collection does not mean the send
 * failed.
 */
class SendMessagesResponse final {
  public:
    /**
     * @brief Returns the available per-partition commit information.
     * @return Confirmations owned by this response. The reference remains
     *         valid while this SendMessagesResponse remains alive.
     */
    [[nodiscard]] const std::vector<SendMessagesConfirmation> &Confirmations() const & noexcept {
        return confirmations_;
    }

    [[nodiscard]] std::vector<SendMessagesConfirmation> Confirmations() && noexcept {
        return std::move(confirmations_);
    }

  private:
    explicit SendMessagesResponse(std::vector<SendMessagesConfirmation> confirmations)
        : confirmations_(std::move(confirmations)) {}

    static SendMessagesResponse FromFfi(const ffi::SendMessagesResponse &response);

    friend class IggyBlockingClient;

    std::vector<SendMessagesConfirmation> confirmations_;
};

/**
 * @brief When the offsets of the messages that a read returns are stored.
 */
enum class CommitPolicy : std::uint8_t {
    /** Nothing is stored. The caller commits checkpoints. The default. */
    Manual = 0,
    /**
     * The server stores the offset of the last message of each read as part of the read, in one round trip. While the
     * primary stays up a message is delivered at most once. A failover before the store replicates can deliver the
     * last batch again. A reader stores the offsets of the batches that it reads ahead, so a crash loses the batches
     * that the application did not take: up to the effective prefetch budget, which holds at least 32 batches.
     */
    OnRead = 1,
    /** A reader stores the latest counted position, as its AutoCommit says. A one-shot poll refuses it. */
    Auto = 2,
};

/**
 * @brief When a message counts for CommitPolicy::Auto.
 */
enum class CommitAfter : std::uint8_t {
    /** When the caller asks for the next batch or closes the reader. */
    Processing = 0,
    /** When the batch is handed over. */
    Delivery = 1,
    /** Only when the caller marks its checkpoint with PartitionReader::Mark(). */
    Marked = 2,
};

/**
 * @brief The event on which CommitPolicy::Auto also stores.
 */
class CommitEvery final {
  public:
    enum class Kind : std::uint8_t {
        /** Each counted batch of a reader. */
        Message = 0,
        /** Count() counted messages of a partition since its last store. */
        Messages = 1,
        /** The last message of each batch. */
        Batch = 2,
    };

    static CommitEvery Message() { return CommitEvery(Kind::Message, 0); }

    /** @param count Counted messages between two stores. Zero is refused when the options are used. */
    static CommitEvery Messages(std::uint32_t count) { return CommitEvery(Kind::Messages, count); }

    static CommitEvery Batch() { return CommitEvery(Kind::Batch, 0); }

    [[nodiscard]] Kind GetKind() const noexcept { return kind_; }

    /** @return The count of Kind::Messages, zero otherwise. */
    [[nodiscard]] std::uint32_t Count() const noexcept { return count_; }

  private:
    CommitEvery(Kind kind, std::uint32_t count) : kind_(kind), count_(count) {}

    Kind kind_;
    std::uint32_t count_;
};

/**
 * @brief When CommitPolicy::Auto stores.
 *
 * A default AutoCommit stores every 10,000 messages or every 5 seconds,
 * whichever comes first, after processing. It also stores when the reader
 * closes. It needs an interval or an event, otherwise the options are refused
 * when they are used.
 */
class AutoCommit final {
  public:
    AutoCommit();

    /** @return The interval of the stores, or `std::nullopt`. */
    [[nodiscard]] std::optional<std::chrono::microseconds> Interval() const noexcept { return interval_; }

    /** @param interval Store the latest counted position at this interval, not zero, or never on a timer. */
    AutoCommit &SetInterval(std::optional<std::chrono::microseconds> interval) noexcept {
        interval_ = interval;
        return *this;
    }

    /** @return The event of the stores, or `std::nullopt`. */
    [[nodiscard]] const std::optional<CommitEvery> &Every() const noexcept { return every_; }

    /** @param every Also store on this event, or on none. */
    AutoCommit &SetEvery(std::optional<CommitEvery> every) noexcept {
        every_ = every;
        return *this;
    }

    [[nodiscard]] CommitAfter After() const noexcept { return after_; }

    AutoCommit &SetAfter(CommitAfter after) noexcept {
        after_ = after;
        return *this;
    }

  private:
    std::optional<std::chrono::microseconds> interval_;
    std::optional<CommitEvery> every_;
    CommitAfter after_ = CommitAfter::Processing;
};

/**
 * @brief The limits of one read and when its offsets are stored.
 *
 * A read is a poll of one partition, or a fetch that a PartitionReader sends for
 * several partitions of one primary. A fetch applies Count(), MinCount() and
 * MaxBytes() to all of its partitions together. A reader that commits nothing
 * runs several fetches at once, each within these limits, for partitions with
 * more messages waiting.
 *
 * A default PollOptions reads up to 1000 messages and 1 MiB, answers at once,
 * waits for at least one message and stores nothing. A reader or a poll checks
 * the limits when it uses them and throws IggyException for an invalid one.
 */
class PollOptions final {
  public:
    PollOptions();

    [[nodiscard]] std::uint32_t Count() const noexcept { return options_.count; }

    /** @param count Most messages in one read, over all partitions of a fetch. */
    PollOptions &SetCount(std::uint32_t count) noexcept {
        options_.count = count;
        return *this;
    }

    [[nodiscard]] std::chrono::microseconds MaxWait() const noexcept {
        return std::chrono::microseconds(options_.max_wait_micros);
    }

    /** @param max_wait How long the server waits for MinCount() messages, at most 600 s. Zero or less answers at once.
     */
    PollOptions &SetMaxWait(std::chrono::microseconds max_wait) noexcept {
        options_.max_wait_micros = max_wait.count() > 0 ? static_cast<std::uint64_t>(max_wait.count()) : 0;
        return *this;
    }

    [[nodiscard]] std::uint32_t MinCount() const noexcept { return options_.min_count; }

    /** @param min_count Messages to wait for, from 1 to Count(), over all partitions of a fetch. */
    PollOptions &SetMinCount(std::uint32_t min_count) noexcept {
        options_.min_count = min_count;
        return *this;
    }

    [[nodiscard]] std::uint32_t MaxBytes() const noexcept { return options_.max_bytes; }

    /** @param max_bytes Most bytes in one read, over all partitions of a fetch. A first message larger than that comes
     * alone. */
    PollOptions &SetMaxBytes(std::uint32_t max_bytes) noexcept {
        options_.max_bytes = max_bytes;
        return *this;
    }

    [[nodiscard]] CommitPolicy Commit() const noexcept { return static_cast<CommitPolicy>(options_.commit); }

    /** @param commit When offsets are stored. CommitPolicy::Auto uses the AutoCommit of SetAutoCommit(), the default
     * one until then. */
    PollOptions &SetCommit(CommitPolicy commit) noexcept {
        options_.commit = static_cast<ffi::CommitPolicy>(commit);
        return *this;
    }

    /** @return The AutoCommit that CommitPolicy::Auto uses. */
    [[nodiscard]] AutoCommit AutoCommitSettings() const;

    /** @brief Sets CommitPolicy::Auto with these settings. */
    PollOptions &SetAutoCommit(const AutoCommit &auto_commit);

  private:
    friend class IggyBlockingClient;
    friend class ReaderOptions;
    friend class ConsumerOptions;

    ffi::PollOptions options_;
};

/**
 * @brief The position after one delivered message, bound to its partition and
 *        to the partition history that delivered it.
 *
 * Only a polled batch makes one. A commit of it after the partition was deleted
 * and created again is refused instead of landing on the new partition. If the
 * consumer group owner changed while the partition stayed assigned, a reader or
 * consumer commit checks the server's stored offset against its own progress and
 * retries under the installed owner only when the offset is consistent;
 * conflicting progress ends the assignment and fails with
 * ConsumerGroupPartitionNotOwned (5009).
 */
class Checkpoint final {
  public:
    Checkpoint(const Checkpoint &other) : inner_(other.inner_->copy()) {}
    Checkpoint(Checkpoint &&) noexcept = default;
    Checkpoint &operator=(const Checkpoint &other) {
        if (this != &other) {
            inner_ = other.inner_->copy();
        }
        return *this;
    }
    Checkpoint &operator=(Checkpoint &&) noexcept = default;
    ~Checkpoint()                                 = default;

    [[nodiscard]] std::uint32_t PartitionId() const { return inner_->partition_id(); }

    [[nodiscard]] std::uint64_t Offset() const { return inner_->offset(); }

  private:
    explicit Checkpoint(rust::Box<ffi::Checkpoint> inner) : inner_(std::move(inner)) {}

    friend class PolledMessages;
    friend class PartitionReader;
    friend class ReceivedMessage;
    friend class GeoReceivedMessage;
    friend class IggyConsumer;
    friend class IggyGeoConsumer;
    friend class IggyBlockingClient;

    rust::Box<ffi::Checkpoint> inner_;
};

/**
 * @brief Where the next read of one partition starts after a batch.
 *
 * It belongs to the partition of its batch, and a read or a seek of another
 * partition refuses it with InvalidCommand (3).
 */
class Continuation final {
  public:
    Continuation(const Continuation &other) : inner_(other.inner_->copy()) {}
    Continuation(Continuation &&) noexcept = default;
    Continuation &operator=(const Continuation &other) {
        if (this != &other) {
            inner_ = other.inner_->copy();
        }
        return *this;
    }
    Continuation &operator=(Continuation &&) noexcept = default;
    ~Continuation()                                   = default;

    /** @return The strategy kind: offset, timestamp, first, last or next. */
    [[nodiscard]] std::string Kind() const { return std::string(inner_->kind()); }

    [[nodiscard]] std::uint64_t Value() const { return inner_->value(); }

  private:
    explicit Continuation(rust::Box<ffi::Continuation> inner) : inner_(std::move(inner)) {}

    friend class PolledMessages;
    friend class PartitionReader;
    friend class IggyConsumer;
    friend class IggyGeoConsumer;
    friend class ReadException;
    friend class IggyBlockingClient;

    rust::Box<ffi::Continuation> inner_;
};

/**
 * @brief One batch of one partition, as a poll or a reader delivered it.
 *
 * Its checkpoints name the messages as they were delivered.
 */
class PolledMessages final {
  public:
    PolledMessages(PolledMessages &&) noexcept            = default;
    PolledMessages &operator=(PolledMessages &&) noexcept = default;
    PolledMessages(const PolledMessages &)                = delete;
    PolledMessages &operator=(const PolledMessages &)     = delete;

    [[nodiscard]] std::uint32_t PartitionId() const noexcept { return partition_id_; }

    [[nodiscard]] std::uint64_t CurrentOffset() const noexcept { return current_offset_; }

    [[nodiscard]] std::uint32_t Count() const noexcept { return static_cast<std::uint32_t>(messages_.size()); }

    [[nodiscard]] const std::vector<IggyMessagePolled> &Messages() const noexcept { return messages_; }

    /**
     * @brief The position after the last message, to commit the whole batch.
     * @throws IggyException for an empty batch.
     */
    [[nodiscard]] ::iggy::Checkpoint Checkpoint() const;

    /**
     * @brief The position after the message at `index`, to commit a processed part of the batch.
     * @throws IggyException for an index out of range.
     */
    [[nodiscard]] ::iggy::Checkpoint CheckpointAt(std::size_t index) const;

    /** @brief The position after the batch, for the next read of its partition. */
    [[nodiscard]] ::iggy::Continuation Continuation() const;

  private:
    explicit PolledMessages(rust::Box<ffi::PolledBatch> batch);

    friend class PartitionReader;
    friend class PendingPoll;
    friend class IggyBlockingClient;

    std::uint32_t partition_id_;
    std::uint64_t current_offset_;
    // Shared with each IggyMessagePolled so payloads stay valid without copying.
    std::shared_ptr<rust::Box<ffi::PolledBatch>> batch_;
    std::vector<IggyMessagePolled> messages_;
};

/**
 * @brief A failed read of a PartitionReader. The reader stays usable after it
 *        and retries by itself.
 */
class ReadException : public IggyException {
  public:
    /** @return The partition of the error, or `std::nullopt` for an error of the whole reader. */
    [[nodiscard]] std::optional<std::uint32_t> PartitionId() const noexcept { return partition_id_; }

    /**
     * @return For a message that does not decode, the continuation after it,
     *         to pass to PartitionReader::Seek(). Otherwise `nullptr`.
     */
    [[nodiscard]] const ::iggy::Continuation *Skip() const noexcept { return skip_.get(); }

    /**
     * @return True when the reader stopped the partition after six refusals
     *         in a row that a retry does not change, such as `unauthorized`.
     *         Only a Seek() of the partition reads it again. While a lost
     *         read is still pending, such a stop arrives as
     *         `fetch_progress_uncertain` (14010) with an empty Lost(), and
     *         this flag is then false.
     */
    [[nodiscard]] bool IsLastingRefusal() const noexcept { return lasting_refusal_; }

    /** @return True if the assignment ended. Resume reading without abandoning or seeking. */
    [[nodiscard]] bool Revoked() const noexcept { return revoked_; }

    /** @return The first potentially missing offset, or `std::nullopt` if unknown. */
    [[nodiscard]] std::optional<std::uint64_t> FirstMissing() const noexcept { return first_missing_; }

    /**
     * @return For a gap of offsets this reader skipped after a lost read and
     *         could not deliver, the first and last skipped offset, with the
     *         error `fetch_progress_uncertain`. That gap can include offsets
     *         committed by the lost read that retention or a refusal prevented
     *         reading again, as well as offsets another consumer group member
     *         processed after an owner change. When Revoked() is also true, the lost poll committed the range before a
     * rebalance moved the partition and no member delivers it automatically. Otherwise a read error without a gap
     * returns `std::nullopt`. This error stops nothing and needs no Seek(). A batch that the reader holds after the
     * range comes next, and a Seek() before the application takes it drops it. If the reader stopped the partition, the
     * error that stopped it comes after that batch.
     */
    [[nodiscard]] std::optional<std::pair<std::uint64_t, std::uint64_t>> Lost() const noexcept { return lost_; }

  protected:
    ReadException(const std::string &message, ffi::ReadErrorInfo &error);

  private:
    friend class PartitionReader;
    friend class IggyConsumer;
    // The unit tests have no server to fail a read, so they build one through this class.
    friend class ReadExceptionTestPeer;

    std::optional<std::uint32_t> partition_id_;
    // Shared, so that copying the exception cannot throw.
    std::shared_ptr<const ::iggy::Continuation> skip_;
    bool lasting_refusal_;
    bool revoked_;
    std::optional<std::uint64_t> first_missing_;
    std::optional<std::pair<std::uint64_t, std::uint64_t>> lost_;
};

/**
 * @brief The settings of a PartitionReader. A setting left unset keeps its default.
 */
class ReaderOptions final {
  public:
    ReaderOptions() = default;

    /** @param partitions The partitions of a standalone consumer, which needs them. A consumer group reads its
     * assignment. */
    ReaderOptions &SetPartitions(std::vector<std::uint32_t> partitions) {
        partitions_ = std::move(partitions);
        return *this;
    }

    /** @param start Where a partition starts. Default next. With CommitPolicy::OnRead, an existing stored offset
     * takes precedence. Other commit policies use this strategy even when an offset is stored. A continuation is
     * refused. */
    ReaderOptions &SetStart(const PollingStrategy &start) {
        start_ = start;
        return *this;
    }

    /** @param options The options of each request. Default: the poll defaults with a five-second wait. */
    ReaderOptions &SetPollOptions(const PollOptions &options) {
        poll_options_ = options;
        return *this;
    }

    /** @param prefetch_bytes Requested encoded bytes in flight and queued. Default 16 MiB. The Rust reader raises
     * the effective budget to at least 32 full batches and preserves larger budgets. */
    ReaderOptions &SetPrefetchBytes(std::uint32_t prefetch_bytes) noexcept {
        prefetch_bytes_ = prefetch_bytes;
        return *this;
    }

    /** @param prefetch_messages Requested messages in flight and queued. Default 16,000. The Rust reader raises
     * the effective budget to at least 32 full batches and preserves larger budgets. */
    ReaderOptions &SetPrefetchMessages(std::uint32_t prefetch_messages) noexcept {
        prefetch_messages_ = prefetch_messages;
        return *this;
    }

  private:
    [[nodiscard]] ffi::ReaderOptions ToFfi() const;

    friend class IggyBlockingClient;

    std::vector<std::uint32_t> partitions_;
    std::optional<PollingStrategy> start_;
    std::optional<PollOptions> poll_options_;
    std::optional<std::uint32_t> prefetch_bytes_;
    std::optional<std::uint32_t> prefetch_messages_;
};

/**
 * @brief A poll that runs in the background, from
 *        IggyBlockingClient::StartPollMessages().
 *
 * Wait for its batch in steps, or cancel it. Destroying it cancels the poll.
 */
class PendingPoll final {
  public:
    PendingPoll(PendingPoll &&) noexcept            = default;
    PendingPoll &operator=(PendingPoll &&) noexcept = default;
    PendingPoll(const PendingPoll &)                = delete;
    PendingPoll &operator=(const PendingPoll &)     = delete;

    /**
     * @brief Waits up to `timeout` for the batch of the poll.
     * @return The batch, or `std::nullopt` while the poll still runs. The
     *         batch is empty when a deferred poll found no message in its max wait.
     * @throws IggyException for a failed poll, and after the batch was
     *         returned or a cancelled poll ended without a reply. If Cancel()
     *         ran after the poll finished, after an independent error such as
     *         `transient_not_accepted` from admission timeout, or while a
     *         committing reply was in flight, one subsequent Wait() still
     *         returns that batch or throws its error.
     */
    std::optional<PolledMessages> Wait(std::chrono::microseconds timeout);

    /**
     * @brief Requests cancellation of the poll, also while another thread waits.
     *
     * On binary transports (TCP, QUIC, WebSocket), Cancel() aborts an unsent
     * CommitPolicy::OnRead poll before dispatch or sends a server-side cancel
     * frame for a parked poll so the server stores nothing if no message was
     * read yet, waiting up to two seconds for the server's one definitive reply.
     * Over HTTP there is no server-side cancel frame: once an OnRead HTTP
     * request has been sent, the server may still wait up to max_wait and
     * advance the stored offset, and Cancel() retains that in-flight HTTP task
     * so one subsequent Wait() delivers any committed batch instead of
     * discarding it. If the poll already finished or a committing reply was on
     * its way, Cancel() preserves that result for one subsequent Wait() (or
     * delivers it to a concurrent Wait()). Destroying PendingPoll without Wait()
     * aborts immediately without blocking and discards any unread batch.
     */
    void Cancel();

  private:
    explicit PendingPoll(rust::Box<ffi::PendingPoll> poll) : poll_(std::move(poll)) {}

    friend class IggyBlockingClient;

    rust::Box<ffi::PendingPoll> poll_;
};

/**
 * @brief Reads the partitions of a topic in batches, with routing, prefetch
 *        and the position of each partition inside.
 *
 * IggyBlockingClient::Reader() builds one. Its calls are safe from several
 * threads: Commit() and Mark() do not wait behind Next() or Seek(), and Next()
 * releases its handle lock while waiting so Seek(), Partitions() and Close()
 * run without waiting for Next()'s timeout. Destroying it stops its work
 * without waiting, moves no offset back and does not leave a consumer group:
 * call Close().
 */
class PartitionReader final {
  public:
    PartitionReader(PartitionReader &&) noexcept            = default;
    PartitionReader &operator=(PartitionReader &&) noexcept = default;
    PartitionReader(const PartitionReader &)                = delete;
    PartitionReader &operator=(const PartitionReader &)     = delete;

    /**
     * @brief Waits up to `timeout` for the next batch of one partition.
     * @return The batch, or `std::nullopt` when the time ran out. With
     *         CommitPolicy::OnRead, a zero timeout checks for a ready batch
     *         without clearing demand so a read it starts can arrive on a later
     *         call; a positive timeout stops new reads until the next call and,
     *         on binary transports, cancels parked committing reads on the
     *         server (very short positive timeouts may expire before the worker
     *         starts a read). Over HTTP there is no server-side cancel frame,
     *         so a parked OnRead request already sent can still advance the
     *         stored offset and deliver its late batch on a later read.
     * @throws ReadException for a failed read, IggyException after Close().
     */
    std::optional<PolledMessages> Next(std::chrono::microseconds timeout);

    /**
     * @brief Stores the offset of a checkpoint that this reader delivered.
     *
     * C++ cannot cancel the call, so it ends at a deadline 10 s after its
     * start, counting any wait on an in-flight Close(): after a refusal for an
     * earlier owner (5009), the read of the new owner retries only until then,
     * and the call throws the refusal. If the store outcome is unknown, the
     * reader abandons the operation on the client and throws
     * `transient_not_committed` (without an operation ID), so a later Commit()
     * settles the offset.
     * @throws IggyException with CommitPolicy::OnRead, for a checkpoint this
     *         reader did not deliver, and for a failed store.
     */
    void Commit(const Checkpoint &checkpoint);

    /**
     * @brief Counts a checkpoint that this reader delivered under CommitPolicy::Auto.
     * @throws IggyException without CommitPolicy::Auto and for a checkpoint this reader did not deliver.
     */
    void Mark(const Checkpoint &checkpoint);

    /**
     * @brief Sets the next read position of a partition and drops its queued batches.
     *
     * With CommitPolicy::OnRead, a seek to an offset above 0 first stores the
     * offset before it, so a restart resumes at the new position. A seek to
     * offset 0 or PollingStrategy::First() deletes the stored offset, and a
     * seek to a timestamp stores the offset before the first message at the
     * timestamp, if there is one. Every other seek stores nothing. The call
     * ends at a deadline 10 s after its start, including any lock or hold wait,
     * and reports an abandoned uncertain write as `transient_not_committed`.
     * @throws IggyException for a partition this reader does not read, for a
     *         group partition that left the assignment or whose stored offset
     *         another member advanced (`consumer_group_partition_not_owned`,
     *         where client ID 0 means a local check), for a lost OnRead read
     *         ambiguous with a trim (`fetch_progress_uncertain`), and for a
     *         failed read, lookup, store or delete, after which nothing moved.
     */
    void Seek(std::uint32_t partition_id, const PollingStrategy &start);

    /** @brief Moves a partition to a continuation of one of its batches, or past a message with ReadException::Skip().
     */
    void Seek(std::uint32_t partition_id, const Continuation &continuation);

    /** @return The partitions of a standalone consumer, or the current assignment of a group member. */
    [[nodiscard]] std::vector<std::uint32_t> Partitions() const;

    /**
     * @brief Stops the reader. With CommitPolicy::Auto it stores the latest
     *        counted positions, with CommitPolicy::OnRead it moves the offsets
     *        back to the last delivered messages, and a group reader then
     *        leaves its group. A concurrent Close() waits until the first one
     *        finishes and returns without re-throwing its error.
     */
    void Close();

  private:
    explicit PartitionReader(rust::Box<ffi::PartitionReader> reader) : reader_(std::move(reader)) {}

    friend class IggyBlockingClient;

    rust::Box<ffi::PartitionReader> reader_;
};

/**
 * @brief One message that an IggyConsumer handed over.
 */
class ReceivedMessage final {
  public:
    [[nodiscard]] std::uint32_t PartitionId() const noexcept { return partition_id_; }

    /** @return The offset of the newest message of the partition when it was polled. */
    [[nodiscard]] std::uint64_t CurrentOffset() const noexcept { return current_offset_; }

    [[nodiscard]] const IggyMessagePolled &Message() const noexcept { return message_; }

    /** @return The position after the message, to commit or mark it. */
    [[nodiscard]] const ::iggy::Checkpoint &Checkpoint() const noexcept { return checkpoint_; }

  private:
    ReceivedMessage(const ffi::ReceivedMessageInfo &info, rust::Box<ffi::ReceivedMessageHandle> received);
    ReceivedMessage(std::uint32_t partition_id,
                    std::uint64_t current_offset,
                    IggyMessagePolled message,
                    ::iggy::Checkpoint checkpoint)
        : partition_id_(partition_id),
          current_offset_(current_offset),
          message_(std::move(message)),
          checkpoint_(std::move(checkpoint)) {}

    friend class GeoReceivedMessage;
    friend class IggyConsumer;

    std::uint32_t partition_id_;
    std::uint64_t current_offset_;
    IggyMessagePolled message_;
    ::iggy::Checkpoint checkpoint_;
};

/**
 * @brief The settings of an IggyConsumer. A setting left unset keeps its default.
 */
class ConsumerOptions final {
  public:
    ConsumerOptions() = default;

    /** @param partitions The partitions of a standalone consumer, which needs them. A group consumer ignores them. */
    ConsumerOptions &SetPartitions(std::vector<std::uint32_t> partitions) {
        partitions_ = std::move(partitions);
        return *this;
    }

    /** @param start Where a partition starts. Default next. With CommitPolicy::OnRead, an existing stored offset
     * takes precedence. Other commit policies use this strategy even when an offset is stored. */
    ConsumerOptions &SetStart(const PollingStrategy &start) {
        start_ = start;
        return *this;
    }

    /** @param options The options of each request and the commit policy. Default: the poll defaults with a five-second
     * wait. */
    ConsumerOptions &SetPollOptions(const PollOptions &options) {
        poll_options_ = options;
        return *this;
    }

    /** @param prefetch_bytes Requested encoded bytes in flight and queued. Default 16 MiB. The Rust reader raises
     * the effective budget to at least 32 full batches and preserves larger budgets. */
    ConsumerOptions &SetPrefetchBytes(std::uint32_t prefetch_bytes) noexcept {
        prefetch_bytes_ = prefetch_bytes;
        return *this;
    }

    /** @param prefetch_messages Requested messages in flight and queued. Default 16,000. The Rust reader raises
     * the effective budget to at least 32 full batches and preserves larger budgets. */
    ConsumerOptions &SetPrefetchMessages(std::uint32_t prefetch_messages) noexcept {
        prefetch_messages_ = prefetch_messages;
        return *this;
    }

    /** @param allow_replay Hand over again the messages that a seek back reads twice. Default false. */
    ConsumerOptions &SetAllowReplay(bool allow_replay) noexcept {
        allow_replay_ = allow_replay;
        return *this;
    }

    /** @param create_group Whether a group consumer creates its group when the group does not exist, also when it
     * joins again after a session loss. Default true. With false, nothing is created: a group that the lookup before
     * the join does not find fails with consumer_group_name_not_found (5003), and a group that is deleted between
     * that lookup and the join fails with consumer_group_id_not_found (5000). Over HTTP, which cannot join a group,
     * a group consumer fails with feature_unavailable (5) before the lookup, whatever this option says. A standalone
     * consumer ignores it. */
    ConsumerOptions &SetCreateGroup(bool create_group) noexcept {
        create_group_ = create_group;
        return *this;
    }

  private:
    [[nodiscard]] ffi::ConsumerOptions ToFfi() const;

    friend class IggyBlockingClient;

    std::vector<std::uint32_t> partitions_;
    std::optional<PollingStrategy> start_;
    std::optional<PollOptions> poll_options_;
    std::optional<std::uint32_t> prefetch_bytes_;
    std::optional<std::uint32_t> prefetch_messages_;
    bool allow_replay_ = false;
    bool create_group_ = true;
};

/**
 * @brief Hands over the messages of a topic one at a time, through one
 *        PartitionReader, with the commit policy of its PollOptions.
 *
 * IggyBlockingClient::StandaloneConsumer() and GroupConsumer() build one. Its
 * calls are safe from several threads: Commit() and Mark() do not wait behind
 * Next() or Seek(), and Next() releases its handle lock while waiting.
 * Destroying it stops its work without waiting and stores nothing: call
 * Close().
 */
class IggyConsumer final {
  public:
    IggyConsumer(IggyConsumer &&) noexcept            = default;
    IggyConsumer &operator=(IggyConsumer &&) noexcept = default;
    IggyConsumer(const IggyConsumer &)                = delete;
    IggyConsumer &operator=(const IggyConsumer &)     = delete;

    /**
     * @brief Waits up to `timeout` for the next message.
     *
     * Under CommitAfter::Processing it counts the message handed over before.
     * With CommitPolicy::OnRead, a zero timeout keeps demand so a read it
     * starts can arrive on a later call, while a positive timeout stops new
     * reads and (on binary transports) cancels parked committing reads when it
     * expires (very short positive timeouts may expire before the worker starts
     * a read).
     *
     * @return The message, or `std::nullopt` when the time ran out.
     * @throws ReadException for a failed read, IggyException after Close().
     */
    std::optional<ReceivedMessage> Next(std::chrono::microseconds timeout);

    /**
     * @brief Stores the offset of a checkpoint that this consumer handed over.
     *
     * The call ends at a deadline 10 s after its start, as
     * PartitionReader::Commit() does.
     * @throws IggyException with CommitPolicy::OnRead and for a failed store.
     */
    void Commit(const Checkpoint &checkpoint);

    /**
     * @brief Counts a checkpoint that this consumer handed over under CommitPolicy::Auto.
     * @throws IggyException without CommitPolicy::Auto and for a checkpoint this consumer did not hand over.
     */
    void Mark(const Checkpoint &checkpoint);

    /**
     * @brief Sets the next read position of a partition.
     *
     * With CommitPolicy::OnRead, a seek to an offset above 0 first stores the
     * offset before it, so a restart resumes at the new position. A seek to
     * offset 0 or PollingStrategy::First() deletes the stored offset, and a
     * seek to a timestamp stores the offset before the first message at the
     * timestamp, if there is one. Every other seek stores nothing. The call
     * ends at a deadline 10 s after its start, as Commit() does.
     * @throws IggyException for a partition this consumer does not read, for a
     *         group partition that left the assignment or whose stored offset
     *         another member advanced (`consumer_group_partition_not_owned`,
     *         where client ID 0 means a local check), for a lost OnRead read
     *         ambiguous with a trim (`fetch_progress_uncertain`), and for a
     *         failed read, lookup, store or delete, after which nothing moved.
     */
    void Seek(std::uint32_t partition_id, const PollingStrategy &start);
    void Seek(std::uint32_t partition_id, const Continuation &continuation);

    /**
     * @brief Stops the consumer. With CommitPolicy::Auto it stores the latest
     *        counted positions, with CommitPolicy::OnRead it moves the offsets
     *        back to the last handed over messages, and a group consumer then
     *        leaves its group. A concurrent Close() waits until the first one
     *        finishes and returns without re-throwing its error.
     * @throws IggyException if storing the final counted offsets under CommitPolicy::Auto fails or times out.
     */
    void Close();

  private:
    explicit IggyConsumer(rust::Box<ffi::IggyConsumer> consumer) : consumer_(std::move(consumer)) {}

    friend class IggyBlockingClient;

    rust::Box<ffi::IggyConsumer> consumer_;
};

/**
 * @brief The topics of a geo topic that an IggyGeoConsumer reads.
 */
enum class GeoSources : std::uint8_t {
    /** The topic in this cluster and each of its shadow topics. */
    Both,
    /** Only the topic in this cluster: the messages written in this datacenter. */
    LocalOnly,
    /** Only the shadow topics: the messages written in the other datacenters. */
    ShadowsOnly,
};

/**
 * @brief Where a message of an IggyGeoConsumer was written: the topic in this
 *        cluster, or the shadow topic that serves the log of another datacenter.
 */
class GeoOrigin final {
  public:
    GeoOrigin(const GeoOrigin &other) : inner_(other.inner_->copy()) {}
    GeoOrigin(GeoOrigin &&) noexcept = default;
    GeoOrigin &operator=(const GeoOrigin &other) {
        if (this != &other) {
            inner_ = other.inner_->copy();
        }
        return *this;
    }
    GeoOrigin &operator=(GeoOrigin &&) noexcept = default;
    ~GeoOrigin()                                = default;

    /**
     * @return The origin of the datacenter that wrote the message, or
     *         `std::nullopt` for the topic in this cluster, because a client
     *         cannot read the origin of the cluster it is connected to.
     */
    [[nodiscard]] std::optional<std::string> Name() const {
        return IsLocal() ? std::nullopt : std::make_optional(std::string(inner_->name()));
    }

    [[nodiscard]] bool IsLocal() const { return inner_->is_local(); }

    [[nodiscard]] bool IsShadow() const { return !IsLocal(); }

    friend bool operator==(const GeoOrigin &left, const GeoOrigin &right) { return left.inner_->equals(*right.inner_); }
    friend bool operator!=(const GeoOrigin &left, const GeoOrigin &right) { return !(left == right); }

  private:
    explicit GeoOrigin(rust::Box<ffi::GeoOrigin> inner) : inner_(std::move(inner)) {}

    friend class GeoReadException;
    friend class GeoReceivedMessage;
    friend class IggyGeoConsumer;

    rust::Box<ffi::GeoOrigin> inner_;
};

/**
 * @brief A failed read of one topic of an IggyGeoConsumer, or of its search for
 *        shadow topics. The consumer stays usable after it, and the other
 *        topics read on.
 */
class GeoReadException final : public ReadException {
  public:
    /**
     * @return The origin of the topic of the error, to pass to
     *         IggyGeoConsumer::Seek(), or `nullptr` for an error of the consumer
     *         itself, such as a listing of the streams that failed.
     */
    [[nodiscard]] const GeoOrigin *Origin() const noexcept { return origin_.get(); }

    /** @return The stream of that topic, which can be a shadow stream. `nullptr` when Origin() is. */
    [[nodiscard]] const std::string *Stream() const noexcept { return stream_.get(); }

  private:
    GeoReadException(const std::string &message, ffi::GeoReadErrorInfo &error);

    friend class IggyGeoConsumer;
    friend class ReadExceptionTestPeer;

    // Shared, so that copying the exception cannot throw.
    std::shared_ptr<const GeoOrigin> origin_;
    std::shared_ptr<const std::string> stream_;
};

/**
 * @brief One message that an IggyGeoConsumer handed over. Its offset, its
 *        partition and the order hold within one origin.
 */
class GeoReceivedMessage final {
  public:
    [[nodiscard]] std::uint32_t PartitionId() const noexcept { return received_.PartitionId(); }

    /** @return The offset of the newest message of the partition when it was polled. */
    [[nodiscard]] std::uint64_t CurrentOffset() const noexcept { return received_.CurrentOffset(); }

    [[nodiscard]] const IggyMessagePolled &Message() const noexcept { return received_.Message(); }

    /** @return The position after the message, to commit or mark it. */
    [[nodiscard]] const ::iggy::Checkpoint &Checkpoint() const noexcept { return received_.Checkpoint(); }

    [[nodiscard]] const GeoOrigin &Origin() const noexcept { return origin_; }

  private:
    explicit GeoReceivedMessage(rust::Box<ffi::GeoReceivedMessageHandle> received);

    friend class IggyGeoConsumer;

    ReceivedMessage received_;
    GeoOrigin origin_;
};

/**
 * @brief The settings of an IggyGeoConsumer that an IggyConsumer does not have.
 */
class GeoConsumerOptions final {
  public:
    GeoConsumerOptions() = default;

    /** @param sources The topics to read. Default GeoSources::Both. */
    GeoConsumerOptions &SetSources(GeoSources sources) noexcept {
        sources_ = sources;
        return *this;
    }

    /**
     * @param interval How often the consumer looks for shadow topics that appeared or went away. Default five seconds.
     * @throws IggyException when @p interval is not positive.
     */
    GeoConsumerOptions &SetDiscoveryInterval(std::chrono::microseconds interval) {
        if (interval <= std::chrono::microseconds::zero()) {
            throw IggyException("Discovery interval must be positive");
        }
        discovery_interval_ = interval;
        return *this;
    }

  private:
    [[nodiscard]] ffi::GeoConsumerOptions ToFfi() const;

    friend class IggyBlockingClient;

    GeoSources sources_ = GeoSources::Both;
    std::optional<std::chrono::microseconds> discovery_interval_;
};

/**
 * @brief Reads a geo topic and its shadow topics as one consumer, through one
 *        consumer group name.
 *
 * IggyBlockingClient::GeoGroupConsumer() builds one. Each topic is a separate
 * log with its own group of that name, its own offsets and its own partition
 * assignment. Order holds within one origin and partition only. The consumer
 * starts reading a shadow topic that appears and stops reading one that is gone
 * during its calls of Next().
 *
 * Its calls are safe from several threads: Next() releases its handle lock
 * while waiting so Commit(), Mark(), Seek() and Close() run without waiting for
 * Next()'s timeout. Destroying it stops its work without waiting and stores
 * nothing: call Close().
 */
class IggyGeoConsumer final {
  public:
    IggyGeoConsumer(IggyGeoConsumer &&) noexcept            = default;
    IggyGeoConsumer &operator=(IggyGeoConsumer &&) noexcept = default;
    IggyGeoConsumer(const IggyGeoConsumer &)                = delete;
    IggyGeoConsumer &operator=(const IggyGeoConsumer &)     = delete;

    /**
     * @brief Waits up to `timeout` for the next message of any topic, as IggyConsumer::Next() does.
     *
     * With CommitPolicy::OnRead, a zero timeout keeps demand across logs so a
     * read it starts can arrive on a later call, while a positive timeout stops
     * new reads and (on binary transports) cancels parked committing reads when
     * it expires (very short positive timeouts may expire before the worker
     * starts a read).
     *
     * @return The message, or `std::nullopt` when the time ran out.
     * @throws GeoReadException for a failed read of one topic or a failed search for shadow topics, and after Close().
     */
    std::optional<GeoReceivedMessage> Next(std::chrono::microseconds timeout);

    /**
     * @brief Stores the offset of a checkpoint in the topic that handed it over, as IggyConsumer::Commit() does.
     * @throws IggyException also for a checkpoint of a shadow topic that is gone.
     */
    void Commit(const Checkpoint &checkpoint);

    /** @brief Counts a checkpoint under CommitPolicy::Auto, as IggyConsumer::Mark() does. */
    void Mark(const Checkpoint &checkpoint);

    /**
     * @brief Sets the next read position of a partition in the topic of @p origin, as IggyConsumer::Seek() does.
     *
     * Take the origin from the GeoReadException that stopped the partition.
     * @throws IggyException also when the consumer reads no topic of @p origin.
     */
    void Seek(const GeoOrigin &origin, std::uint32_t partition_id, const PollingStrategy &start);
    void Seek(const GeoOrigin &origin, std::uint32_t partition_id, const Continuation &continuation);

    /**
     * @brief Closes the consumer of each topic, as IggyConsumer::Close() does. A second call does nothing.
     * @throws IggyException with the first error. Every topic closes whatever the others return.
     */
    void Close();

  private:
    explicit IggyGeoConsumer(rust::Box<ffi::GeoConsumer> consumer) : consumer_(std::move(consumer)) {}

    friend class IggyBlockingClient;

    rust::Box<ffi::GeoConsumer> consumer_;
};

/**
 * @brief Owning client connection to an Apache Iggy server.
 *
 * Create instances with Builder or FromConnectionString(). The client owns a
 * handle to the underlying Rust client. Destroying the C++ object releases that
 * handle. Readers, consumers and producers share the client's heartbeat task,
 * which stops once the client and every handle built from it are dropped, on
 * Shutdown() for every transport (including HTTP), or on Disconnect() for
 * binary transports. Over HTTP, Disconnect() leaves the heartbeat active until
 * Shutdown() or last-owner drop.
 *
 * Builder initializes a TCP client. To use QUIC, HTTP, or WebSocket, create the
 * client with FromConnectionString().
 *
 * Concurrent calls on the same client are safe. The object must remain alive
 * and must not be moved while any call is in progress. Moving, assigning, or
 * destroying a client concurrently with a call on it is undefined behavior.
 *
 * A Rust SDK error populates IggyException::Code() and IggyException::Kind()
 * on every method that sends a request, on PendingPoll::Wait(), and on the
 * calls of PartitionReader and IggyConsumer. EncryptionKeyFingerprint() and an
 * invalid key passed to CreateStream() populate them too. C++ and
 * bridge-local argument validation failures have no structured error details.
 * GetMetadataChanges() and the page methods are the exception: they report
 * every invalid query as invalid_command, including one the bridge refuses.
 *
 * @code{.cpp}
 * auto client{iggy::IggyBlockingClient::Builder()
 *                 .WithServerAddress("127.0.0.1:8090")
 *                 .Build()};
 * client.Connect();
 * client.Login("iggy", "iggy");
 * client.Shutdown();
 * @endcode
 */
class IggyBlockingClient final {
  public:
    class Builder;
    static constexpr std::chrono::seconds kDefaultResolutionTimeout{30};

    /** @brief IggyBlockingClient is move-only. */
    IggyBlockingClient(const IggyBlockingClient &)            = delete;
    IggyBlockingClient &operator=(const IggyBlockingClient &) = delete;

    /**
     * @brief Transfers ownership of a client.
     * @param other Client whose connection ownership is transferred.
     *
     * The moved-from client may be destroyed or assigned a new value, but must
     * not be used for client operations.
     */
    IggyBlockingClient(IggyBlockingClient &&other) noexcept;

    /**
     * @brief Replaces this client by taking ownership from another client.
     * @param other Client whose connection ownership is transferred.
     * @return Reference to this client.
     *
     * Any Rust client handle currently owned by this object is released first.
     * Call Shutdown() before replacing a connected client. The moved-from
     * client must not be used for client operations.
     */
    IggyBlockingClient &operator=(IggyBlockingClient &&other) noexcept;

    /**
     * @brief Releases the handle to the underlying Rust client.
     *
     * The heartbeat task stays alive while any reader, consumer or producer
     * built from this client is still alive, and stops once the last one drops.
     * Cleanup errors cannot be reported from the destructor.
     */
    ~IggyBlockingClient();

    /**
     * @brief Creates a client from an Iggy connection string.
     *
     * Connection strings use one of these forms:
     *
     * - `iggy://<credentials>@<host>:<port>[?<options>]` for TCP.
     * - `iggy+tcp://<credentials>@<host>:<port>[?<options>]` for TCP.
     * - `iggy+quic://<credentials>@<host>:<port>[?<options>]` for QUIC.
     * - `iggy+http://<credentials>@<host>:<port>[?<options>]` for HTTP.
     * - `iggy+ws://<credentials>@<host>:<port>[?<options>]` for WebSocket.
     *
     * Credentials are either `<username>:<password>` or a personal access
     * token. Multiple query parameters are separated with `&`.
     *
     * Connection string examples:
     *
     * - Username and password:
     *   `iggy+tcp://iggy:iggy@127.0.0.1:8090`
     * - Personal access token:
     *   `iggy+tcp://iggypat-1234567890abcdef@127.0.0.1:8090`
     * - TCP with TLS:
     *   `iggy+tcp://iggy:iggy@localhost:8090?tls=true&tls_domain=localhost`
     *
     * TCP accepts these query parameters:
     *
     * - `tls=<bool>`
     * - `tls_domain=<string>`
     * - `tls_ca_file=<path>`
     * - `tls_validate_certificate=<bool>` (default `true`)
     * - `reconnection_max_retries=<uint32|unlimited>` (`reconnection_retries` is deprecated)
     * - `reconnection_interval=<duration>`
     * - `reestablish_after=<duration>`
     * - `heartbeat_interval=<duration>`
     * - `nodelay=<bool>`
     * - `max_pending_operations=<positive integer>`
     * - `max_pending_operation_bytes=<positive integer>`
     *
     * QUIC accepts these query parameters:
     *
     * - `response_buffer_size=<uint64>`
     * - `max_concurrent_bidi_streams=<uint64>`
     * - `datagram_send_buffer_size=<uint64>`
     * - `initial_mtu=<uint16>`
     * - `send_window=<uint64>`
     * - `receive_window=<uint64>`
     * - `keep_alive_interval=<uint64>`
     * - `max_idle_timeout=<uint64>`
     * - `tls_validate_certificate=<bool>` (default `false`, `validate_certificate` is deprecated)
     * - `heartbeat_interval=<duration>`
     * - `reconnection_max_retries=<uint32|unlimited>`
     * - `reconnection_interval=<duration>`
     * - `reestablish_after=<duration>` (`reconnection_reestablish_after` is deprecated)
     * - `max_pending_operations=<positive integer>`
     * - `max_pending_operation_bytes=<positive integer>`
     *
     * HTTP accepts these query parameters:
     *
     * - `heartbeat_interval=<duration>`
     * - `retries=<uint32>`
     *
     * WebSocket accepts these query parameters:
     *
     * - `heartbeat_interval=<duration>`
     * - `reconnection_max_retries=<uint32|unlimited>` (`reconnection_retries` is deprecated)
     * - `reconnection_interval=<duration>`
     * - `reestablish_after=<duration>`
     * - `read_buffer_size=<unsigned integer>`
     * - `write_buffer_size=<unsigned integer>`
     * - `max_write_buffer_size=<unsigned integer>`
     * - `max_message_size=<unsigned integer>`
     * - `max_frame_size=<unsigned integer>`
     * - `accept_unmasked_frames=<bool>`
     * - `tls=<bool>`
     * - `tls_domain=<string>`
     * - `tls_ca_file=<path>`
     * - `tls_validate_certificate=<bool>` (default `false`)
     * - `max_pending_operations=<positive integer>`
     * - `max_pending_operation_bytes=<positive integer>`
     *
     * Durations use Iggy duration syntax, such as `500ms`, `5s`, or `1min`.
     * Boolean values are `true` or `false`.
     * The `tls` and `tls_validate_certificate` options reject all other values.
     * Disabling certificate validation leaves the connection vulnerable to server impersonation.
     * For retry, cooldown and certificate validation options, the last occurrence
     * of a key or alias wins. Malformed values fail in any position.
     *
     * Credentials embedded in the connection string configure automatic login
     * for Connect() and later reconnections. This method parses configuration
     * but does not establish a network connection.
     *
     * @param connection_string Connection string containing client configuration.
     * @return Configured, disconnected client.
     * @throws IggyException if the connection string is invalid or the client
     *         cannot be created.
     */
    static IggyBlockingClient FromConnectionString(std::string connection_string);

    /**
     * @brief Connects to the configured Iggy server.
     *
     * Establishes the configured transport connection and starts heartbeat
     * processing. If automatic login was configured, authentication is also
     * performed.
     *
     * @note HTTP is stateless; connecting initializes heartbeat processing but
     *       does not open a persistent transport connection.
     * @note Repeated calls do not start additional heartbeat tasks. An existing
     *       heartbeat task is reused while it is still running.
     * @note The default reconnection limit is unlimited. If the server remains
     *       unavailable, this method keeps retrying and blocks the caller. Use
     *       WithReconnectionMaxRetries() to bound the wait.
     * @throws IggyException if automatic authentication fails, or if a finite
     *         reconnection limit is configured and exhausted.
     */
    void Connect();

    /**
     * @brief Disconnects from the configured Iggy server.
     *
     * Disconnect is temporary. It drops the active transport connection and
     * changes the client state to disconnected, but keeps the client reusable.
     * Call Connect() to establish a new connection. Configured automatic login
     * is applied when reconnecting.
     * For binary transports, disconnect also drops all retained mutations
     * without settling their outcomes. They cannot be resolved after reconnecting.
     * An interrupted binary CommitPolicy::OnRead poll fails with fetch_progress_uncertain. The closed link cannot
     * deliver a late reply. The partition stays blocked across reconnects with partition_lane_blocked until
     * AbandonOperation() releases it.
     *
     * @note The disconnect holds until the next Connect(): requests fail and
     *       nothing reconnects the client in the background, even with
     *       automatic login configured.
     * @note The HTTP transport is stateless and leaves any active heartbeat
     *       running until Shutdown() or until the client and every handle built
     *       from it are dropped.
     * @throws IggyException if the client cannot disconnect cleanly.
     * @see Shutdown()
     */
    void Disconnect();

    /**
     * @brief Shuts down the client and its background tasks.
     *
     * Shutdown is terminal for stateful transports. It gracefully closes the
     * active transport where supported, releases transport resources, stops the
     * heartbeat task on every transport (including HTTP), and changes the client
     * state to shutdown. Binary operations then fail with a client-shutdown
     * error. Create a new client instead of reusing a shut-down client.
     *
     * @note On HTTP there is no persistent socket to close, but Shutdown() still
     *       stops the heartbeat task immediately.
     * @throws IggyException if shutdown fails.
     * @see Disconnect()
     */
    void Shutdown();

    /**
     * @brief Returns the transport of the client and the address of the
     *        metadata primary that it knows.
     *
     * Over TCP, QUIC, and WebSocket the address is the endpoint of the
     * metadata primary as soon as a cluster roster names it, also before the
     * client has an open link to that node. Before that it is the endpoint of
     * the first link that answered Connect(), and without one the configured
     * address. So a client of a follower reports the primary once it read the
     * roster, whether or not it reaches the primary. Over HTTP it is the URL of
     * the API. The call sends no request.
     *
     * @return The transport and the server address.
     * @throws IggyException if the client handle is unavailable.
     */
    ConnectionInfo GetConnectionInfo();

    /**
     * @brief Returns the stable identity of the cluster.
     * @throws IggyException if the read fails.
     */
    ClusterIdentity GetClusterIdentity();

    /**
     * @brief Returns the advertised replica roster.
     * @throws IggyException if the read fails.
     */
    ClusterMetadata GetClusterMetadata();

    /**
     * @brief Returns one page of members. Use the revision for subsequent mutations.
     * @throws IggyException if the read fails.
     */
    ClusterMembers GetClusterMembersPage(const PageQuery &query = {});

    /**
     * @brief Returns the selected operation with one page of group progress.
     * @throws IggyException if the read fails.
     */
    ClusterOperation GetClusterOperation(const ClusterOperationSelector &selector, const PageQuery &query = {});

    /**
     * @name Cluster mutations
     *
     * Use the revision from GetClusterMembersPage(). When retrying a request after losing its reply,
     * reuse the original request ID, revision and arguments to recover its receipt.
     * @throws IggyException if input is invalid, the revision changed or the operation fails.
     * @{
     */
    /** @brief Admit a learner with a cluster-bound grant verifier. */
    ClusterMutation AdmitClusterNode(const AdmitClusterNode &request);

    /** @brief Cancel a pending operation or close a maintenance window by operation ID. */
    ClusterMutation CancelClusterOperation(const CancelClusterOperation &request);

    /** @brief Move a partition to target_nodes and designate its first primary. */
    ClusterMutation MoveClusterPartition(const MoveClusterPartition &request);

    /** @brief Move a node's copies away before releasing its disk. */
    ClusterMutation EvacuateClusterNode(const EvacuateClusterNode &request);

    /** @brief Spread copies over the specified nodes in ascending node ID order. */
    ClusterMutation RedistributeClusterNodes(const RedistributeClusterNodes &request);

    /** @brief Move the departing node's copies to the designated empty spare. */
    ClusterMutation ReplaceClusterNode(const ReplaceClusterNode &request);

    /** @brief Open a maintenance window. */
    ClusterMutation MaintainClusterNode(const MaintainClusterNode &request);

    /** @brief Promote bound learners to metadata voters and name the first primary. */
    ClusterMutation PromoteMetadataVoters(const PromoteMetadataVoters &request);

    /** @brief Remove a metadata voter and designate a remaining voter as primary. */
    ClusterMutation RemoveMetadataVoter(const RemoveMetadataVoter &request);

    /** @brief Activate the target release level from the expected source level. */
    ClusterMutation ActivateRelease(const ActivateRelease &request);
    /** @} */

    /**
     * @brief Authenticates with a username and password.
     *
     * For TCP, QUIC, and WebSocket, call Connect() first. A successful login
     * leaves the transport connected and marks the session authenticated. For
     * HTTP, the returned access token is stored by the client and used for
     * subsequent authenticated requests.
     *
     * @param username Iggy user name.
     * @param password Iggy user password.
     * @return Information about the authenticated session.
     * @throws IggyException if authentication fails.
     */
    LoginInfo Login(std::string username, std::string password);

    /**
     * @brief Authenticates with a personal access token.
     *
     * For TCP, QUIC, and WebSocket, call Connect() first. A successful login
     * leaves the transport connected and marks the session authenticated as
     * the owner of the token. For HTTP, the returned access token is stored by
     * the client and used for subsequent authenticated requests.
     *
     * @param token Personal access token that CreatePersonalAccessToken()
     *        returned.
     * @return Information about the authenticated session.
     * @throws IggyException if authentication fails, for example for a token
     *         that was deleted or that expired.
     * @see Builder::WithPersonalAccessToken()
     */
    LoginInfo LoginWithPersonalAccessToken(const std::string &token);

    /**
     * @brief Ends the current authenticated session.
     *
     * Logout does not disconnect the transport. For binary transports, the
     * client returns to the connected but unauthenticated state. For HTTP, the
     * stored access token is cleared after the server accepts the logout.
     * Protected operations require another successful Login() or an automatic
     * login during reconnection.
     *
     * @throws IggyException if logout fails.
     * @see Disconnect()
     */
    void Logout();

    /**
     * @brief Retrieves one user by numeric ID or name.
     *
     * An authenticated user may retrieve its own account without the global
     * read-users grant. Reading another account requires read-users or
     * manage-users permission. The result is a snapshot and includes the
     * target user's optional permission assignment.
     *
     * @param user User to retrieve, addressed by numeric ID or name.
     * @return Details for the requested user, or std::nullopt when the user
     *         does not exist.
     * @throws IggyException if the client is unavailable or unauthenticated;
     *         the identifier is invalid; the caller lacks permission; or the
     *         request fails.
     */
    std::optional<UserInfoDetails> GetUser(const Identifier &user);

    /**
     * @brief Lists user summaries visible to the authenticated caller, in ID order.
     *
     * The summaries omit permissions. Use GetUser() to retrieve one user's
     * permission assignment.
     *
     * The list is read in pages, so it is not one consistent read: a user
     * that someone creates or deletes during the read can appear or not
     * appear. Over TCP, QUIC, and WebSocket the client reads pages of 1,000
     * users. Over HTTP the server builds the list from its pages and sends one
     * reply. GetUsersPage() reads one page.
     *
     * @return User summaries observed by the server for this request.
     * @throws IggyException if the client is unavailable or unauthenticated;
     *         the caller lacks read-users or manage-users permission; or the
     *         request fails. Over TCP, QUIC, and WebSocket it also throws when
     *         the server answers a page with the cursor it was sent.
     */
    std::vector<UserInfo> GetUsers();

    /**
     * @brief Reads one page of the user summaries.
     *
     * @param query Order, direction, limit, cursor, and name filter of the page.
     * @return One page of user summaries.
     * @throws IggyException with Kind() invalid_command before anything is
     *         sent when NamedPageQuery refuses @p query. Also if the client is
     *         unavailable or unauthenticated; the caller lacks read-users or
     *         manage-users permission; the server refuses the query; or the
     *         request fails.
     */
    UsersPage GetUsersPage(const NamedPageQuery &query);

    /**
     * @brief Lists the personal access tokens owned by the authenticated caller.
     *
     * The result carries token names and expiry only. The server shows a
     * secret token string only when the token is created.
     *
     * @return One entry per token, empty when the caller has none.
     * @throws IggyException if the client is unavailable or unauthenticated, or
     *         the request fails.
     */
    std::vector<PersonalAccessTokenInfo> GetPersonalAccessTokens();

    /**
     * @brief Deletes one of the caller's personal access tokens.
     *
     * A failed or unknown transport outcome can leave the deletion committed;
     * list the tokens before retrying.
     *
     * @param name Name of the token to delete.
     * @throws IggyException if @p name is empty or exceeds 255 bytes; the
     *         client is unavailable or unauthenticated; the token does not
     *         exist; or the request fails.
     */
    void DeletePersonalAccessToken(std::string name);

    /**
     * @brief Creates a user account.
     *
     * User names must contain between 3 and 50 bytes and be unique. Passwords
     * must contain between 3 and 100 bytes. An inactive account is created but
     * cannot authenticate. Passing `std::nullopt` assigns no permission object;
     * passing a default-constructed Permissions assigns an explicit permission
     * object with no enabled grants.
     *
     * A failed or unknown transport outcome can leave the user created. Query
     * the account by name before retrying this request.
     *
     * @param username Unique user name.
     * @param password Initial user password.
     * @param status Initial authentication status.
     * @param permissions Optional permission assignment.
     * @param options User creation options.
     * @return Details of the newly created user.
     * @throws IggyException if the client is unavailable or unauthenticated,
     *         the name, password, status, permissions, or an option are
     *         invalid, the name is already in use, the caller lacks
     *         manage-users permission, or the request fails.
     */
    UserInfoDetails CreateUser(std::string username,
                               std::string password,
                               UserStatus status,
                               const std::optional<Permissions> &permissions = std::nullopt,
                               const UserCreateOptions &options              = {});

    /**
     * @brief Deletes a user account.
     *
     * The root user cannot be deleted. Deleting another user also removes its
     * permission assignment and personal access tokens. A failed or unknown
     * transport outcome can leave the deletion committed; look up the user
     * before retrying.
     *
     * @param user User to delete, addressed by numeric ID or name.
     * @throws IggyException if the client is unavailable or unauthenticated;
     *         the identifier is invalid; the user does not exist or is the
     *         root user; the caller lacks manage-users permission; or the
     *         request fails.
     */
    void DeleteUser(const Identifier &user);

    /**
     * @brief Changes a user's name, status, and mutable settings.
     *
     * The supplied UserUpdateOptions changes only the settings it contains.
     * Settings left unset retain their current values. A supplied name must
     * contain between 3 and 50 bytes and remain unique. Setting the status to
     * inactive prevents subsequent authentication. An update that changes
     * nothing or sets and resets the same setting is refused before anything
     * is sent. No user setting is resettable. Renaming the authenticated user
     * also updates the credentials the client uses when it reconnects.
     *
     * A failed or unknown transport outcome can leave the update committed.
     * Retrieve the user before retrying with different values.
     *
     * @param user User to update, addressed by numeric ID or name.
     * @param options Settings to change.
     * @throws IggyException if the client is unavailable or unauthenticated,
     *         an identifier, name, status, or option is invalid, an option is
     *         unsupported or not resettable, the user does not exist, the name
     *         is already in use, the caller lacks manage-users permission, or
     *         the request fails.
     */
    void UpdateUser(const Identifier &user, const UserUpdateOptions &options);

    /**
     * @brief Creates a personal access token for the authenticated user.
     *
     * The token string is only returned once upon creation and cannot be
     * retrieved again.
     *
     * Token names must contain between 1 and 255 bytes on binary transports
     * (TCP, QUIC) and between 3 and 30 bytes on HTTP, and must remain unique.
     *
     * For personal access tokens, Expiry::ServerDefault() and Expiry::NeverExpire()
     * both produce a token that never expires. Use Expiry::Duration() to specify
     * a bounded lifetime.
     *
     * @param name Unique token name (1-255 bytes for binary, 3-30 bytes for HTTP).
     * @param expiry Expiry policy for the token. ServerDefault() and NeverExpire() mean no expiry.
     * @return The raw token string.
     * @throws IggyException if the client is unavailable or unauthenticated;
     *         the name or expiry is invalid; the name is already in use; or the
     *         request fails.
     */
    std::string CreatePersonalAccessToken(std::string name, const Expiry &expiry);

    /**
     * @brief Creates a top-level stream in the cluster metadata.
     *
     * A stream is the top-level namespace for topics. This creates no topics,
     * partitions, or messages. Its name must be unique, non-empty, and no more
     * than 255 UTF-8 bytes.
     *
     * StreamCreateOptions may carry the stream's own encryption key. The key
     * travels in the request, the server stores it wrapped and never returns
     * it, and the result reports only its source and fingerprints. Without a
     * key, a server with encryption enabled generates one for the stream. An
     * invalid key is refused before anything is sent.
     *
     * A transport failure after submission can leave the stream created. Look
     * it up by name before retrying or choosing another name.
     *
     * @param name Unique stream name.
     * @param options Stream creation options.
     * @return Details of the newly created, topic-less stream.
     * @throws IggyException if the client is unavailable or unauthenticated,
     *         the name, the key, or an option is invalid, the name is already
     *         in use, the caller lacks stream-management permission, or the
     *         request fails.
     */
    StreamDetails CreateStream(std::string name, const StreamCreateOptions &options = {});

    /**
     * @brief Renames a stream or changes its mutable settings.
     *
     * The supplied StreamUpdateOptions changes only the settings it contains.
     * Renaming keeps the stream's ID, encryption key, and data. An update that
     * changes nothing is refused before anything is sent. No stream setting
     * is resettable.
     *
     * @param stream Stream to update, addressed by numeric ID or name.
     * @param options Settings to change.
     * @throws IggyException if the client is unavailable, the caller lacks
     *         stream-management permission, a value is invalid, a setting is
     *         not updatable or resettable, the stream does not exist, the name
     *         is already taken, or the request fails.
     */
    void UpdateStream(const Identifier &stream, const StreamUpdateOptions &options);

    /**
     * @brief Lists stream summaries visible to the authenticated user, in ID order.
     *
     * The summaries exclude per-topic details. Use GetStream() for those.
     *
     * The list is read in pages, so it is not one consistent read: a stream
     * that someone creates or deletes during the read can appear or not
     * appear. Over TCP, QUIC, and WebSocket the client reads pages of 1,000
     * streams. Over HTTP the server builds the list from its pages and sends
     * one reply. GetStreamsPage() reads one page.
     *
     * @return Stream summaries visible to the authenticated user.
     * @throws IggyException if the client is unavailable or unauthenticated,
     *         or the request fails. Over TCP, QUIC, and WebSocket it also
     *         throws when the server answers a page with the cursor it was
     *         sent.
     */
    std::vector<Stream> GetStreams();

    /**
     * @brief Reads one page of the stream summaries.
     *
     * @param query Order, direction, limit, cursor, and name filter of the page.
     * @return One page of the stream summaries the caller may read.
     * @throws IggyException with Kind() invalid_command before anything is
     *         sent when NamedPageQuery refuses @p query. Also if the client is
     *         unavailable or unauthenticated; the server refuses the query; or
     *         the request fails.
     */
    StreamsPage GetStreamsPage(const NamedPageQuery &query);

    /**
     * @brief Retrieves one stream by numeric ID or name.
     *
     * The result includes observed aggregate statistics and topic summaries.
     * It does not include partition details or messages, and its statistics can
     * become stale immediately after the request completes.
     *
     * @param stream Stream to retrieve. Numeric IDs remain stable if a stream
     *        is renamed.
     * @return Details for the requested stream, or std::nullopt when the
     *         stream does not exist.
     * @throws IggyException if the client is unavailable or unauthenticated;
     *         the caller lacks read permission; or the metadata read fails.
     */
    std::optional<StreamDetails> GetStream(const Identifier &stream);

    /**
     * @brief Deletes a stream and all of its topics, partitions, and messages.
     *
     * This is irreversible. A transport failure after submission can leave the
     * deletion committed, so query the stream before retrying this request.
     *
     * @param stream Stream to delete, addressed by numeric ID or name.
     * @throws IggyException if the client is unavailable, the caller lacks
     *         stream-management permission, the stream does not exist, or the
     *         request fails.
     */
    void DeleteStream(const Identifier &stream);

    /**
     * @brief Creates a topic and its initial partitions in a stream.
     *
     * The server creates the topic's initial partitions and applies the
     * supplied TopicCreateOptions. Settings left unset use the server default.
     * Use SetRawEntries() for supported settings without a dedicated setter.
     * A dedicated setter takes precedence when it configures the same setting.
     *
     * @param stream Parent stream, addressed by numeric ID or name.
     * @param name Unique topic name within @p stream.
     * @param options Topic creation options.
     * @return Metadata and initial partition summaries for the created topic.
     * @throws IggyException if the client is unavailable or unauthenticated;
     *         an identifier, name, partition count, or option is invalid; the
     *         stream does not exist; the caller lacks topic-management
     *         permission; or the server rejects or cannot commit the write.
     */
    TopicDetails CreateTopic(const Identifier &stream, std::string name, const TopicCreateOptions &options = {});

    /**
     * @brief Renames a topic, changes its mutable settings, or resets them.
     *
     * The supplied TopicUpdateOptions changes only the settings it contains;
     * settings left unset retain their current values and their provenance.
     * Topic creation settings, such as the compression algorithm, partition
     * count, and segment size, cannot be changed after the topic is created.
     * Use SetRawEntries() for supported mutable settings without a dedicated
     * setter. An update that changes nothing or sets and resets the same
     * setting is refused before anything is sent. A setting without a default
     * cannot be reset.
     *
     * @param stream Parent stream, addressed by numeric ID or name.
     * @param topic Topic to update, addressed by numeric ID or name.
     * @param options Settings to change or reset.
     * @throws IggyException if the client is unavailable or unauthenticated,
     *         an identifier, name, setting, or option is invalid, a setting is
     *         not updatable or resettable, the stream or topic does not exist,
     *         the caller lacks permission, or the server rejects or cannot
     *         commit the write.
     */
    void UpdateTopic(const Identifier &stream, const Identifier &topic, const TopicUpdateOptions &options);

    /**
     * @brief Lists topic summaries in a stream, in ID order.
     *
     * The returned summaries do not include partition details. Use GetTopic()
     * when partition offsets, sizes, and segment counts are needed.
     *
     * The list is read in pages, so it is not one consistent read: a topic
     * that someone creates or deletes during the read can appear or not
     * appear. Over TCP, QUIC, and WebSocket the client reads pages of 1,000
     * topics. Over HTTP the server builds the list from its pages and sends
     * one reply. GetTopicsPage() reads one page.
     *
     * A stream that does not exist, or one the caller may read no topic of,
     * gives an empty list. If the stream goes missing after the first page,
     * the read fails as GetTopicsPage() does.
     *
     * @param stream Parent stream, addressed by numeric ID or name.
     * @return Topic summaries visible to the authenticated user.
     * @throws IggyException if the client is unavailable or unauthenticated,
     *         or the metadata read fails. Over TCP, QUIC, and WebSocket it
     *         also throws when the server answers a page with the cursor it
     *         was sent.
     */
    std::vector<Topic> GetTopics(const Identifier &stream);

    /**
     * @brief Reads one page of the topic summaries in a stream.
     *
     * For a stream that does not exist, or one the caller may read no topic
     * of, the first page is empty and has no Next(). For a caller with a
     * global read grant, a page read with a cursor fails instead, because the
     * stream was deleted during the walk. Over TCP, QUIC, and WebSocket the
     * error is stream_id_not_found (1009). Over HTTP it is resource_not_found
     * (20).
     *
     * @param stream Parent stream, addressed by numeric ID or name.
     * @param query Order, direction, limit, cursor, and name filter of the page.
     * @return One page of the topic summaries the caller may read.
     * @throws IggyException with Kind() invalid_command before anything is
     *         sent when NamedPageQuery refuses @p query. Also if the client is
     *         unavailable or unauthenticated; the identifier is invalid; the
     *         server refuses the query; or the request fails.
     */
    TopicsPage GetTopicsPage(const Identifier &stream, const NamedPageQuery &query);

    /**
     * @brief Retrieves one topic and its partition summaries.
     *
     * The result is an observed metadata read. Partition offsets and retained
     * statistics can change immediately after this call returns.
     *
     * @param stream Parent stream, addressed by numeric ID or name.
     * @param topic Topic to retrieve, addressed by numeric ID or name.
     * @return Topic metadata and one summary per partition, or std::nullopt
     *         when the stream or the topic does not exist.
     * @throws IggyException if the client is unavailable or unauthenticated;
     *         the caller lacks read permission; over TCP, QUIC, or WebSocket,
     *         the topic has more partitions than one reply can hold (server
     *         error 97, read them with GetPartitionsPage()); or the metadata
     *         read fails.
     */
    std::optional<TopicDetails> GetTopic(const Identifier &stream, const Identifier &topic);

    /**
     * @brief Deletes a topic, its partitions, and retained messages.
     *
     * A failed or unknown transport outcome can leave the deletion committed.
     * Query the topic before retrying a destructive request.
     *
     * @param stream Parent stream, addressed by numeric ID or name.
     * @param topic Topic to delete, addressed by numeric ID or name.
     * @throws IggyException if the client is unavailable or unauthenticated;
     *         the stream or topic does not exist; the caller lacks
     *         topic-management permission; or the server rejects or cannot
     *         commit the write.
     */
    void DeleteTopic(const Identifier &stream, const Identifier &topic);

    /**
     * @brief Adds partitions to a topic.
     *
     * New partitions receive IDs after the topic's existing partitions. The
     * requested count must be between 1 and 1000. A transport failure after
     * submission can still leave the partitions created.
     *
     * @param stream Parent stream, addressed by numeric ID or name.
     * @param topic Topic to extend, addressed by numeric ID or name.
     * @param partitions_count Number of partitions to add.
     * @throws IggyException if the client is unavailable or unauthenticated;
     *         an identifier or count is invalid; the stream or topic does not
     *         exist; the caller lacks topic-management permission; or the
     *         request fails.
     */
    void CreatePartitions(const Identifier &stream, const Identifier &topic, std::uint32_t partitions_count);

    /**
     * @brief Deletes the highest-numbered partitions from a topic.
     *
     * The deleted partitions and their retained messages are removed. The
     * requested count must be between 1 and 1000. A transport failure after
     * submission can still leave the deletion committed.
     *
     * @param stream Parent stream, addressed by numeric ID or name.
     * @param topic Topic to shrink, addressed by numeric ID or name.
     * @param partitions_count Number of partitions to delete.
     * @throws IggyException if the client is unavailable or unauthenticated;
     *         an identifier or count is invalid; the stream or topic does not
     *         exist; the caller lacks topic-management permission; or the
     *         request fails.
     */
    void DeletePartitions(const Identifier &stream, const Identifier &topic, std::uint32_t partitions_count);

    /**
     * @brief Reads one page of the partition summaries of a topic.
     *
     * Partition IDs follow creation, so PageOrder::Created reads in ID order
     * too.
     *
     * @param stream Parent stream, addressed by numeric ID or name.
     * @param topic Parent topic, addressed by numeric ID or name.
     * @param query Order, direction, limit, and cursor of the page.
     * @return One page of partition summaries.
     * @throws IggyException with Kind() invalid_command before anything is
     *         sent when PageQuery refuses @p query. Also if the client is
     *         unavailable or unauthenticated; an identifier is invalid; the
     *         stream or topic does not exist; the caller lacks read
     *         permission; the server refuses the query; or the request fails.
     */
    PartitionsPage GetPartitionsPage(const Identifier &stream, const Identifier &topic, const PageQuery &query);

    /**
     * @brief Deletes the oldest sealed segments from one partition.
     *
     * The active segment is never deleted. If fewer sealed segments exist than
     * requested, every sealed segment is selected. A count of zero, or a
     * partition with no sealed segments, succeeds without deleting data. The
     * server commits a truncation watermark before local replicas remove the
     * selected segment files.
     *
     * A failed or unknown transport outcome can leave the truncation committed.
     * Inspect the partition before retrying this destructive request.
     *
     * @param stream Parent stream, addressed by numeric ID or name.
     * @param topic Parent topic, addressed by numeric ID or name.
     * @param partition_id Numeric partition ID.
     * @param segments_count Maximum number of oldest sealed segments to delete.
     * @throws IggyException if the client is unavailable or unauthenticated;
     *         an identifier or partition is invalid; the stream, topic, or
     *         partition does not exist; the caller lacks topic-management
     *         permission; or the request fails.
     */
    void DeleteSegments(const Identifier &stream,
                        const Identifier &topic,
                        std::uint32_t partition_id,
                        std::uint32_t segments_count);

    /**
     * @brief Creates a consumer group for a topic.
     *
     * The group name must be unique within the topic, non-empty, and no more
     * than 255 UTF-8 bytes. The new group initially has no members.
     *
     * The server assigns consumer group IDs monotonically. Deleting a group
     * and recreating it with the same name is allowed, but the recreated group
     * receives a new ID rather than reusing the deleted group's ID.
     *
     * @param stream Parent stream, addressed by numeric ID or name.
     * @param topic Parent topic, addressed by numeric ID or name.
     * @param name Unique consumer group name within @p topic.
     * @return Details of the newly created consumer group.
     * @throws IggyException if the client is unavailable or unauthenticated;
     *         an identifier or the name is invalid; the stream or topic does
     *         not exist; the name is already in use; the caller lacks
     *         stream- or topic-management permission; or the request fails.
     */
    ConsumerGroupDetails CreateConsumerGroup(const Identifier &stream, const Identifier &topic, std::string name);

    /**
     * @brief Retrieves one consumer group and its current members.
     *
     * The returned details are a snapshot. Membership and partition
     * assignments can change immediately after this call returns.
     *
     * @param stream Parent stream, addressed by numeric ID or name.
     * @param topic Parent topic, addressed by numeric ID or name.
     * @param group Consumer group to retrieve, addressed by numeric ID or name.
     * @return Consumer group metadata and member details, or std::nullopt
     *         when the consumer group does not exist. Over HTTP, also when the
     *         stream or topic does not exist, because the server answers each
     *         of them with the same status, 404.
     * @throws IggyException if the client is unavailable or unauthenticated;
     *         an identifier is invalid; the stream or topic does not exist,
     *         except over HTTP; the caller lacks read permission; or the
     *         metadata read fails.
     */
    std::optional<ConsumerGroupDetails> GetConsumerGroup(const Identifier &stream,
                                                         const Identifier &topic,
                                                         const Identifier &group);

    /**
     * @brief Lists consumer group summaries for a topic, in ID order.
     *
     * The summaries include member and partition counts but omit individual
     * member details. Use GetConsumerGroup() to retrieve those details.
     *
     * The server reports a missing parent stream or topic as an error. An empty
     * result means both parent resources existed when the request was
     * evaluated.
     *
     * The list is read in pages, so it is not one consistent read: a group
     * that someone creates or deletes during the read can appear or not
     * appear. Over TCP, QUIC, and WebSocket the client reads pages of 1,000
     * groups. Over HTTP the server builds the list from its pages and sends one
     * reply. GetConsumerGroupsPage() reads one page.
     *
     * @param stream Parent stream, addressed by numeric ID or name.
     * @param topic Parent topic, addressed by numeric ID or name.
     * @return Consumer group summaries for the requested topic.
     * @throws IggyException if the client is unavailable or unauthenticated;
     *         an identifier is invalid; the stream or topic does not exist;
     *         the caller lacks read permission; or the metadata read fails.
     *         Over TCP, QUIC, and WebSocket it also throws when the server
     *         answers a page with the cursor it was sent.
     */
    std::vector<ConsumerGroup> GetConsumerGroups(const Identifier &stream, const Identifier &topic);

    /**
     * @brief Reads one page of the consumer group summaries of a topic.
     *
     * Group IDs follow creation, so PageOrder::Created reads in ID order too.
     *
     * @param stream Parent stream, addressed by numeric ID or name.
     * @param topic Parent topic, addressed by numeric ID or name.
     * @param query Order, direction, limit, cursor, and name filter of the page.
     * @return One page of consumer group summaries.
     * @throws IggyException with Kind() invalid_command before anything is
     *         sent when NamedPageQuery refuses @p query. Also if the client is
     *         unavailable or unauthenticated; an identifier is invalid; the
     *         stream or topic does not exist; the caller lacks read
     *         permission; the server refuses the query; or the request fails.
     */
    ConsumerGroupsPage GetConsumerGroupsPage(const Identifier &stream,
                                             const Identifier &topic,
                                             const NamedPageQuery &query);

    /**
     * @brief Deletes a consumer group from a topic.
     *
     * A failed or unknown transport outcome can leave the deletion committed.
     * Query the topic's consumer groups before retrying this request.
     *
     * @param stream Parent stream, addressed by numeric ID or name.
     * @param topic Parent topic, addressed by numeric ID or name.
     * @param group Consumer group to delete, addressed by numeric ID or name.
     * @throws IggyException if the client is unavailable or unauthenticated;
     *         an identifier is invalid; the stream, topic, or consumer group
     *         does not exist; the caller lacks stream- or topic-management
     *         permission; or the request fails.
     */
    void DeleteConsumerGroup(const Identifier &stream, const Identifier &topic, const Identifier &group);

    /**
     * @brief Joins the current client to a consumer group.
     *
     * The server assigns topic partitions among the group's members. Joining
     * the same group again does not add a second membership for this client.
     * Joining consumer groups over HTTP is not supported.
     *
     * @param stream Parent stream, addressed by numeric ID or name.
     * @param topic Parent topic, addressed by numeric ID or name.
     * @param group Consumer group to join, addressed by numeric ID or name.
     * @throws IggyException if the client is unavailable or unauthenticated;
     *         an identifier is invalid; the stream, topic, or consumer group
     *         does not exist; the caller lacks read permission; the transport
     *         does not support group membership; or the request fails.
     */
    void JoinConsumerGroup(const Identifier &stream, const Identifier &topic, const Identifier &group);

    /**
     * @brief Removes the current client from a consumer group.
     *
     * The server reassigns partitions among the remaining group members.
     * The client must currently belong to the group; leaving twice or leaving
     * without first joining fails. Leaving consumer groups over HTTP is not
     * supported.
     *
     * @param stream Parent stream, addressed by numeric ID or name.
     * @param topic Parent topic, addressed by numeric ID or name.
     * @param group Consumer group to leave, addressed by numeric ID or name.
     * @throws IggyException if the client is unavailable or unauthenticated;
     *         an identifier is invalid; the stream, topic, or consumer group
     *         does not exist; this client is not a member; the caller lacks
     *         read permission; the transport does not support group
     *         membership; or the request fails.
     */
    void LeaveConsumerGroup(const Identifier &stream, const Identifier &topic, const Identifier &group);

    /**
     * @brief Stores an offset for a consumer or consumer group.
     *
     * The server accepts offsets from zero through the partition's current
     * offset, inclusive. It rejects every offset for an empty partition and
     * any offset beyond the current offset. Storing another value for the same
     * consumer and partition replaces the previous value.
     *
     * For a consumer group, the group must exist and the current client must
     * own @p partition_id in that group. This ownership fence does not apply to
     * individual consumers.
     *
     * The request takes the partition context its cached route reports. After
     * another client deleted and recreated the partition, one call can fail
     * with HistoryUnavailable (87), or ConsumerGroupPartitionNotOwned (5009)
     * for a consumer group. The failed route is dropped and the next call
     * routes again. StoreConsumerPosition() stores under the context that
     * delivered the offset instead.
     *
     * @param consumer Consumer identity that owns the offset.
     * @param stream Parent stream, addressed by numeric ID or name.
     * @param topic Parent topic, addressed by numeric ID or name.
     * @param partition_id Partition whose offset is stored. TCP, QUIC, and
     *        WebSocket require a value. Only HTTP permits `std::nullopt` to
     *        omit the partition. The maximum `std::uint32_t` value is rejected
     *        because it is reserved by the FFI representation.
     * @param offset Message offset to store.
     * @throws IggyException if an identifier, partition, or offset is invalid;
     *         the partition is absent on a binary transport (invalid_identifier);
     *         the resource does not exist; the client is unauthenticated; the
     *         caller lacks permission; or the request fails.
     */
    void StoreConsumerOffset(const Consumer &consumer,
                             const Identifier &stream,
                             const Identifier &topic,
                             std::optional<std::uint32_t> partition_id,
                             std::uint64_t offset);

    /**
     * @brief Stores the offset of a checkpoint under the partition context
     *        that delivered it.
     *
     * Every retry keeps the context of @p checkpoint. The store fails instead
     * of landing on a recreated partition or under a newer consumer-group
     * owner. Otherwise it behaves as StoreConsumerOffset() with the partition
     * of @p checkpoint.
     *
     * @param consumer Consumer identity that owns the offset.
     * @param stream Parent stream, addressed by numeric ID or name.
     * @param topic Parent topic, addressed by numeric ID or name.
     * @param checkpoint Position after a delivered message, from a batch
     *        that PollMessages() or PartitionReader::Next() returned.
     * @throws IggyException if the partition was deleted or recreated after
     *         the context of @p checkpoint was captured (HistoryUnavailable,
     *         87), if this client no longer owns the partition in the consumer
     *         group (ConsumerGroupPartitionNotOwned, 5009), or for any reason
     *         StoreConsumerOffset() throws.
     */
    void StoreConsumerPosition(const Consumer &consumer,
                               const Identifier &stream,
                               const Identifier &topic,
                               const Checkpoint &checkpoint);

    /**
     * @brief Deletes the stored offset of the partition of a checkpoint.
     *
     * Over TCP, QUIC, and WebSocket, the checkpoint's context prevents deleting
     * the offset of a recreated partition or a newer consumer-group owner.
     * Over HTTP, this behaves as DeleteConsumerOffset() for the checkpoint's
     * partition and does not send its context. The offset of @p checkpoint is
     * not used.
     *
     * @param consumer Consumer identity that owns the offset.
     * @param stream Parent stream, addressed by numeric ID or name.
     * @param topic Parent topic, addressed by numeric ID or name.
     * @param checkpoint Position after a delivered message of the partition,
     *        from a batch that PollMessages() or PartitionReader::Next()
     *        returned.
     * @throws IggyException if no offset is stored (ConsumerOffsetNotFound,
     *         3021). Over TCP, QUIC, and WebSocket, also if the partition was
     *         deleted or recreated after the context of @p checkpoint was
     *         captured (HistoryUnavailable, 87), or if this client no longer
     *         owns the partition in the consumer group
     *         (ConsumerGroupPartitionNotOwned, 5009).
     */
    void DeleteConsumerPosition(const Consumer &consumer,
                                const Identifier &stream,
                                const Identifier &topic,
                                const Checkpoint &checkpoint);

    /**
     * @brief Reads one partition once.
     *
     * A strategy takes the partition context that the cached route reports.
     * After another client deleted and recreated the partition, one call can
     * fail with HistoryUnavailable (87), or ConsumerGroupPartitionNotOwned
     * (5009) for a consumer group. The failed route is dropped and the next
     * call routes again.
     *
     * With CommitPolicy::OnRead, a lost reply raises FetchProgressUncertain (14010).
     *
     * Progress calls fail with PartitionLaneBlocked (14009) until a definitive late binary reply or AbandonOperation().
     *
     * If the reply arrived first, AbandonOperation() raises OperationNotRetained (14008).
     *
     * @param consumer Consumer identity of the read.
     * @param stream Parent stream, addressed by numeric ID or name.
     * @param topic Parent topic, addressed by numeric ID or name.
     * @param partition_id Partition to read.
     * @param strategy Where the read starts.
     * @param options Limits of the read and when its offset is stored.
     * @return The batch, empty when the partition has no message there.
     * @throws IggyException for CommitPolicy::Auto (invalid_configuration),
     *         invalid options, or a failed read.
     */
    PolledMessages PollMessages(const Consumer &consumer,
                                const Identifier &stream,
                                const Identifier &topic,
                                std::uint32_t partition_id,
                                const PollingStrategy &strategy,
                                const PollOptions &options = PollOptions());

    /**
     * @brief Reads on from the continuation of a batch of the same partition.
     * @throws IggyException as the strategy overload does, and with
     *         InvalidCommand (3) for a continuation of another partition.
     */
    PolledMessages PollMessages(const Consumer &consumer,
                                const Identifier &stream,
                                const Identifier &topic,
                                std::uint32_t partition_id,
                                const Continuation &continuation,
                                const PollOptions &options = PollOptions());

    /**
     * @brief Builds a reader of the partitions of a topic.
     *
     * A consumer group reads the assignment of its member: the reader joins
     * the group here, joins again after a session loss, and leaves it in
     * PartitionReader::Close().
     *
     * @param consumer Consumer identity of the reader.
     * @param stream Parent stream, addressed by numeric ID or name.
     * @param topic Parent topic, addressed by numeric ID or name.
     * @param options Settings of the reader. A standalone consumer needs its partitions.
     * @throws IggyException for invalid options or a failed join.
     */
    PartitionReader Reader(const Consumer &consumer,
                           const Identifier &stream,
                           const Identifier &topic,
                           const ReaderOptions &options = ReaderOptions());

    /**
     * @brief Starts a poll in the background, as PollMessages() does, so the
     *        caller can wait for its batch in steps or cancel it.
     * @throws IggyException for invalid arguments. A failed poll throws from PendingPoll::Wait().
     */
    PendingPoll StartPollMessages(const Consumer &consumer,
                                  const Identifier &stream,
                                  const Identifier &topic,
                                  std::uint32_t partition_id,
                                  const PollingStrategy &strategy,
                                  const PollOptions &options = PollOptions());

    /**
     * @brief Builds and initializes a standalone consumer named `name` that
     *        reads the partitions of @p options.
     * @throws IggyException for invalid options or a failed initialization.
     */
    IggyConsumer StandaloneConsumer(const std::string &name,
                                    const Identifier &stream,
                                    const Identifier &topic,
                                    const ConsumerOptions &options);

    /**
     * @brief Builds and initializes a member of the consumer group `name`.
     *
     * It creates the group if it does not exist, unless
     * ConsumerOptions::SetCreateGroup() turns that off. It joins the group
     * here, reads the assignment of its member, and leaves the group in
     * IggyConsumer::Close().
     *
     * @throws IggyException for invalid options or a failed join. Without
     *         group creation, a group that the lookup before the join does
     *         not find fails with consumer_group_name_not_found (5003), and a
     *         group that is deleted between that lookup and the join fails
     *         with consumer_group_id_not_found (5000). Over HTTP it fails with
     *         feature_unavailable (5), because HTTP cannot join a group.
     */
    IggyConsumer GroupConsumer(const std::string &name,
                               const Identifier &stream,
                               const Identifier &topic,
                               const ConsumerOptions &options = ConsumerOptions());

    /**
     * @brief Builds and initializes a member of the consumer group `name` that
     *        reads a geo topic together with its shadow topics, the topics in
     *        this cluster that serve the logs of the other datacenters.
     *
     * @p stream and @p topic name the topic in this cluster. @p options apply
     * to the consumer of each topic. The call waits for the group of the topic
     * in this cluster and not for those of the shadow topics. It always
     * creates a missing group on a shadow topic.
     *
     * @throws IggyException with invalid_configuration (2) when the consumer
     *         reads the topic in this cluster and that is not a geo topic or
     *         its stream is a shadow stream, with feature_unavailable (5) over
     *         HTTP, and for the errors of GroupConsumer().
     */
    IggyGeoConsumer GeoGroupConsumer(const std::string &name,
                                     const Identifier &stream,
                                     const Identifier &topic,
                                     const GeoConsumerOptions &geo_options = GeoConsumerOptions(),
                                     const ConsumerOptions &options        = ConsumerOptions());

    /**
     * @brief Retrieves the stored offset for a consumer or consumer group.
     *
     * A consumer group offset can be read by an authenticated caller with poll
     * permission even when that client is not a member of the group.
     *
     * An offset created by an auto-commit poll is visible through this method.
     * A local auto-commit cursor can be visible before its durable store has
     * committed.
     *
     * @param consumer Consumer identity that owns the offset.
     * @param stream Parent stream, addressed by numeric ID or name.
     * @param topic Parent topic, addressed by numeric ID or name.
     * @param partition_id Partition whose offset is retrieved, or
     *        `std::nullopt` to omit the partition from the request. The
     *        maximum `std::uint32_t` value is rejected because it is reserved
     *        by the FFI representation.
     * @return Partition state and the stored consumer offset, or std::nullopt
     *         when no offset has been stored, also for a consumer group that
     *         does not exist. Over HTTP, also when the stream, topic or
     *         partition does not exist, because the server answers each of
     *         them with the same status, 404.
     * @throws IggyException if an identifier or partition is invalid; the
     *         stream, topic or partition does not exist, except over HTTP; the
     *         client is unauthenticated; the caller lacks permission; or the
     *         request fails.
     */
    std::optional<ConsumerOffsetInfo> GetConsumerOffset(const Consumer &consumer,
                                                        const Identifier &stream,
                                                        const Identifier &topic,
                                                        std::optional<std::uint32_t> partition_id = std::nullopt);

    /**
     * @brief Deletes the stored offset for a consumer or consumer group.
     *
     * Deletion is not idempotent: deleting an offset that was never stored, or
     * deleting the same offset again, fails. A failed or unknown transport
     * outcome can leave the deletion committed, in which case a retry can fail
     * because the offset is already absent.
     *
     * For a consumer group, the group must exist and the current client must
     * own @p partition_id in that group. This ownership fence does not apply to
     * individual consumers.
     *
     * The request takes the partition context its cached route reports. After
     * another client deleted and recreated the partition, one call can fail
     * with HistoryUnavailable (87), or ConsumerGroupPartitionNotOwned (5009)
     * for a consumer group. The failed route is dropped and the next call
     * routes again.
     *
     * @param consumer Consumer identity that owns the offset.
     * @param stream Parent stream, addressed by numeric ID or name.
     * @param topic Parent topic, addressed by numeric ID or name.
     * @param partition_id Partition whose offset is deleted. TCP, QUIC, and
     *        WebSocket require a value. The `std::nullopt` default is for HTTP
     *        only and omits the partition from its request. The maximum
     *        `std::uint32_t` value is rejected because it is reserved by the
     *        FFI representation.
     * @throws IggyException if an identifier or partition is invalid; the
     *         partition is absent on a binary transport (invalid_identifier); the
     *         resource or stored offset does not exist; the client is
     *         unauthenticated; the caller lacks permission; or the request
     *         fails.
     */
    void DeleteConsumerOffset(const Consumer &consumer,
                              const Identifier &stream,
                              const Identifier &topic,
                              std::optional<std::uint32_t> partition_id = std::nullopt);

    /**
     * @brief Retrieves details for this client connection.
     *
     * The result includes consumer-group memberships observed for the current
     * authenticated connection. HTTP is stateless and does not expose a
     * persistent current connection, so the HTTP transport reports this
     * operation as unavailable.
     *
     * @return Details for the current client connection.
     * @throws IggyException if the client is unavailable or unauthenticated;
     *         the transport does not support the operation; or the request
     *         fails.
     */
    ClientInfoDetails GetMe();

    /**
     * @brief Retrieves one currently connected client by numeric ID.
     *
     * The result is a snapshot containing the connection's observed consumer-
     * group memberships. The connection can disappear immediately after the
     * request completes.
     *
     * @param client_id Server-assigned connection ID.
     * @return Details for the requested client connection, or std::nullopt
     *         when no connection has the ID.
     * @throws IggyException if the client is unavailable or unauthenticated;
     *         the caller lacks read-servers or manage-servers permission; or
     *         the request fails.
     */
    std::optional<ClientInfoDetails> GetClient(std::uint32_t client_id);

    /**
     * @brief Lists client connections currently known to the server.
     *
     * Each entry is a snapshot summary and omits individual consumer-group
     * identifiers. Use GetClient() for membership details.
     *
     * @return Client connection summaries observed for this request.
     * @throws IggyException if the client is unavailable or unauthenticated;
     *         the caller lacks read-servers or manage-servers permission; or
     *         the request fails.
     */
    std::vector<ClientInfo> GetClients();

    /**
     * @brief Returns the option catalog of one resource scope.
     *
     * Each entry names a key with its kind, default, description, and whether
     * an update may set or reset it, whether it is secret, read-only, or
     * critical. Internal keys are not listed.
     *
     * @param scope Resource scope to describe.
     * @return Catalog entries in catalog order.
     * @throws IggyException if the client is unavailable or unauthenticated,
     *         or the request fails.
     */
    std::vector<OptionSpec> DescribeOptions(OptionsScope scope);

    /**
     * @brief Reads one page of the metadata change log or of the current state.
     *
     * The node records one change per public result of a committed metadata
     * operation, such as a stream created, a topic renamed, a user's
     * permissions changed, or a session closed. A mirror keeps a cursor, reads
     * the records after it, and stores the returned MetadataChanges::Next().
     * Records carry option values as the read routes return them and never
     * key material.
     *
     * @param query Start position, groups, time bounds, and page size.
     * @return One page of records or current state items.
     * @throws IggyException with Kind() invalid_command when @p query is
     *         invalid, before anything is sent; with Kind() unauthorized when
     *         the caller is neither root nor holds the global manage_servers
     *         permission; or when the request fails.
     */
    MetadataChanges GetMetadataChanges(const MetadataChangesQuery &query);

    /**
     * @brief Retrieves server process, storage, and resource statistics.
     *
     * The returned fields are an observed snapshot and can change immediately.
     * Process and host measurements describe the server that handles the
     * request; metadata totals describe the state visible to that server.
     *
     * @return Statistics observed for this request.
     * @throws IggyException if the client is unavailable or unauthenticated;
     *         the caller lacks read-servers or manage-servers permission; or
     *         the request fails.
     */
    Stats GetStats();

    /**
     * @brief Sends a non-empty batch of messages to one topic.
     *
     * The partitioning strategy selects one destination for the entire batch.
     * Message and partitioning constraints are validated before the request is
     * sent. Zero message IDs are replaced with generated IDs by the Rust SDK
     * for binary sends and by the server for HTTP sends. The generated IDs
     * can be read back by polling; the C++ input objects are not modified.
     *
     * Delivery is at least once. A failed or unknown transport outcome can
     * leave the batch committed, so retrying may append duplicates. Successful
     * responses can contain no confirmations; see SendMessagesResponse.
     *
     * @param stream Parent stream, addressed by numeric ID or name.
     * @param topic Destination topic, addressed by numeric ID or name.
     * @param partitioning Strategy used to select the destination partition.
     * @param messages Messages to send. The collection must not be empty.
     * @return Available per-partition commit confirmations.
     * @throws IggyException if the client is unavailable or unauthenticated;
     *         an identifier, partitioning strategy, message, or batch is
     *         invalid; the stream, topic, or partition does not exist; the
     *         caller lacks send permission; or the request fails.
     */
    SendMessagesResponse SendMessages(const Identifier &stream,
                                      const Identifier &topic,
                                      const Partitioning &partitioning,
                                      const std::vector<IggyMessageToSend> &messages);

    /**
     * @brief Checks whether the configured server can answer a request.
     *
     * Ping does not require authentication and returns no server data.
     *
     * @throws IggyException if the client is unavailable or the request fails.
     */
    void Ping();

    /**
     * @brief Returns the client's configured heartbeat interval.
     * @return Non-zero interval in microseconds.
     * @note This reads client configuration and does not contact the server.
     * @throws IggyException if this client has been moved from.
     */
    std::chrono::microseconds HeartbeatInterval();

    /**
     * @brief Captures server diagnostics as a ZIP archive.
     *
     * Duplicate snapshot types are removed. SystemSnapshotType::All() must be
     * the only requested type and expands to all production diagnostic
     * sections. The server runs only one snapshot collection at a time; a
     * concurrent request fails. A section that cannot be captured can be
     * omitted while the remaining archive is still returned.
     * The caller must be root or have the global manage_servers permission.
     *
     * @param compression Compression method used for ZIP entries.
     * @param types Non-empty collection of diagnostic sections to capture.
     * @return Complete ZIP archive bytes owned by the caller.
     * @throws IggyException if the client is unavailable or unauthenticated;
     *         the caller is not root and lacks global manage_servers permission; the
     *         requested types are invalid; another snapshot is in progress;
     *         archive creation fails; or the request fails.
     */
    std::vector<std::uint8_t> Snapshot(const SnapshotCompression &compression,
                                       const std::vector<SystemSnapshotType> &types);

    /**
     * @brief Sends one command through the raw Iggy binary protocol.
     *
     * The caller supplies only the command body and receives only the response
     * body; the configured transport adds and removes protocol framing. The
     * command keeps its normal authentication, authorization, and mutation
     * semantics. Session-control commands for login, logout, and registration
     * are rejected so that the SDK's session state cannot be bypassed.
     *
     * Raw message sends require an explicit partition ID. Balanced and keyed
     * partitioning fail with FeatureUnavailable before transmission. Use
     * SendMessages() for those partitioning strategies.
     *
     * @param code Iggy binary-protocol command code.
     * @param payload Command body encoded for @p code.
     * @return Raw response body without protocol framing.
     * @throws IggyException if the transport is HTTP; @p code is a
     *         session-control or unsupported command; the payload is invalid;
     *         the command's access checks fail; or the request fails.
     */
    std::vector<std::uint8_t> SendBinaryRequest(std::uint32_t code, const std::vector<std::uint8_t> &payload);

    /**
     * @brief Sends a non-replicated raw command to a specific cluster replica.
     *
     * Use the typed APIs for writes and partition reads.
     *
     * @throws IggyException with InvalidCommand for replicated or session-control
     *         commands, polls, fetches, deferred-request cancellation, or
     *         consumer-offset reads.
     * @throws IggyException for an unknown replica or a failed request.
     */
    std::vector<std::uint8_t> SendBinaryRequestToReplica(std::uint32_t code,
                                                         const std::vector<std::uint8_t> &payload,
                                                         std::uint8_t replica_id);

    /**
     * @brief Replaces or removes a user's complete permission assignment.
     *
     * Passing `std::nullopt` removes the permission object. Passing a
     * default-constructed Permissions assigns an explicit permission object
     * with no enabled grants. The root user's permissions are immutable.
     *
     * A failed or unknown transport outcome can leave the replacement
     * committed. Retrieve the user before retrying with a different value.
     *
     * @param user User to update, addressed by numeric ID or name.
     * @param permissions Replacement assignment, or `std::nullopt` to remove
     *        the current assignment.
     * @throws IggyException if the client is unavailable or unauthenticated;
     *         the identifier or permissions are invalid; the user does not
     *         exist or is the root user; the caller lacks manage-users
     *         permission; or the request fails.
     */
    void UpdatePermissions(const Identifier &user, const std::optional<Permissions> &permissions);

    /**
     * @brief Changes a user's password after verifying its current value.
     *
     * Both passwords must contain between 3 and 100 bytes. The current password
     * is checked against the target user even when an administrator changes
     * another account. A user may change its own password without manage-users
     * permission; changing another user's password requires that permission.
     *
     * A failed or unknown transport outcome can leave the password changed.
     * Verify which credential works before retrying.
     *
     * @param user User whose password is changed, addressed by numeric ID or
     *        name.
     * @param current_password Target user's current password.
     * @param new_password Replacement password.
     * @throws IggyException if the client is unavailable or unauthenticated;
     *         the identifier or password is invalid; the user does not exist;
     *         the current password does not match; the caller lacks permission;
     *         or the request fails.
     */
    void ChangePassword(const Identifier &user, std::string current_password, std::string new_password);

    /**
     * @brief Retires the geo origin of a datacenter that never returns.
     *
     * The cluster then follows nothing more of the origin: its shadow topics
     * serve what they hold until their retention removes it, and a client can
     * delete them. Retiring an origin that is retired already changes nothing.
     * A datacenter that comes back needs another origin name.
     *
     * @param origin Origin name of the lost datacenter, such as `dc-a`.
     * @throws IggyException with Kind() unauthorized when the caller is
     *         neither root nor holds the global manage_servers permission;
     *         with Kind() invalid_format when no cluster can take @p origin as
     *         its name; or when the request fails.
     */
    void RetireGeoOrigin(const std::string &origin);

    /**
     * @brief Replays a retained operation with its original identity and bytes.
     *
     * Success proves a successful commit without returning the original response
     * payload. A proved committed business rejection throws its original error.
     * Both outcomes release the retained operation and its lane.
     * An operation_uncertain result keeps the original frame and lane for a later
     * resolve. operation_not_retained does not prove that the original command
     * failed or make resending it safe. Disconnect() and session reset drop
     * retained mutations without settling them or allowing later recovery.
     * The client keeps the proved outcomes of its last max_operations replays,
     * also across a session reset. A later resolve of a proved operation returns
     * the same outcome without a request.
     * TCP, QUIC, and WebSocket support recovery; HTTP reports feature_unavailable.
     *
     * @param operation_id ID carried by operation_uncertain or lane_blocked.
     * @param timeout Positive retry budget; defaults to kDefaultResolutionTimeout.
     * @throws IggyException if @p timeout is not positive or cannot form a deadline;
     *         the result is a committed rejection or remains uncertain; the
     *         operation is not retained; recovery is unsupported; or resolution
     *         otherwise fails.
     */
    void ResolveOperation(std::uint64_t operation_id, std::chrono::microseconds timeout = kDefaultResolutionTimeout);

    /**
     * @brief Releases a retained operation and its local lane.
     *
     * A definitive late binary reply can release a poll first. In that case this throws operation_not_retained.
     *
     * Abandonment does not undo or determine the server result. HTTP retains
     * only the poll operations of fetch_progress_uncertain, so it reports
     * operation_not_retained for every other operation.
     *
     * @param operation_id ID carried by operation_uncertain, lane_blocked,
     *        fetch_progress_uncertain, or partition_lane_blocked.
     * @throws IggyException if the operation is not retained, recovery is
     *         unsupported, or the client handle is unavailable.
     */
    void AbandonOperation(std::uint64_t operation_id);

  private:
    explicit IggyBlockingClient(ffi::Client *client);

    [[nodiscard]] ffi::Client *Handle() const;
    void Reset() noexcept;

    ffi::Client *client_;
};

/**
 * @brief Fluent builder for IggyBlockingClient.
 *
 * The builder creates TCP clients only. Use
 * IggyBlockingClient::FromConnectionString() to select another transport.
 * Configuration methods return the builder by reference and may be chained.
 * Unless documented otherwise, settings are validated and applied by Build().
 */
class IggyBlockingClient::Builder final {
  public:
    /**
     * @brief Creates a builder with the default TCP endpoint, 127.0.0.1:8090.
     *
     * Automatic login and TLS are disabled. Reconnection is enabled with
     * unlimited retries, a one-second retry interval, and a five-second delay
     * before reestablishing a previously working connection. The heartbeat
     * interval is five seconds. TCP_NODELAY is disabled. Build() always returns
     * a disconnected client.
     */
    Builder();

    /**
     * @brief Sets the TCP server address.
     *
     * The address is trimmed and validated during Build(). Host names, IPv4,
     * and bracketed IPv6 are accepted. A non-zero port is required.
     *
     * @param server_address Server address in host:port form.
     * @return Reference to this builder.
     * @throws IggyException if @p server_address is empty.
     * @note Build() throws IggyException if the address is invalid.
     */
    Builder &WithServerAddress(std::string server_address);

    /**
     * @brief Enables automatic authentication with user credentials.
     *
     * The credentials are used whenever Connect() establishes a connection,
     * including reconnections. This replaces a previously configured personal
     * access token.
     *
     * @param username Iggy user name.
     * @param password Iggy user password.
     * @return Reference to this builder.
     * @throws IggyException if either credential is empty.
     * @see IggyBlockingClient::Connect()
     * @see IggyBlockingClient::Login()
     */
    Builder &WithAutoLogin(std::string username, std::string password);

    /**
     * @brief Enables automatic authentication with a personal access token.
     *
     * The token is used whenever Connect() establishes a connection, including
     * reconnections. This replaces previously configured username and password
     * credentials.
     *
     * @param token Personal access token.
     * @return Reference to this builder.
     * @throws IggyException if the token is empty.
     * @see IggyBlockingClient::Connect()
     */
    Builder &WithPersonalAccessToken(std::string token);

    /**
     * @brief Sets the maximum number of reconnection attempts.
     *
     * Reconnection is enabled by default. A value of zero disables retries
     * after the initial connection attempt. This replaces a previous call to
     * WithoutReconnectionLimit().
     *
     * @param retries Maximum number of attempts.
     * @return Reference to this builder.
     */
    Builder &WithReconnectionMaxRetries(std::uint32_t retries);

    /**
     * @brief Removes the limit on reconnection attempts.
     *
     * This is the default and replaces a previous finite retry limit.
     *
     * @return Reference to this builder.
     */
    Builder &WithoutReconnectionLimit();

    /**
     * @brief Sets the delay between reconnection attempts.
     *
     * The default interval is one second. This interval applies between failed
     * connection attempts.
     *
     * @param interval Non-negative reconnection interval.
     * @return Reference to this builder.
     * @throws IggyException if @p interval is negative.
     */
    Builder &WithReconnectionInterval(std::chrono::microseconds interval);

    /**
     * @brief Sets the delay before restoring a lost established connection.
     *
     * The default delay is five seconds. This cooldown is distinct from the
     * interval between failed connection attempts.
     *
     * @param duration Non-negative delay.
     * @return Reference to this builder.
     * @throws IggyException if @p duration is negative.
     */
    Builder &WithReestablishAfter(std::chrono::microseconds duration);

    /**
     * @brief Enables or disables TLS.
     *
     * TLS is disabled by default. TLS domain, CA file, and certificate
     * validation settings require TLS to be enabled.
     *
     * @param enabled Whether TLS is enabled.
     * @return Reference to this builder.
     */
    Builder &WithTlsEnabled(bool enabled = true);

    /**
     * @brief Sets the domain used for TLS server-name verification.
     *
     * When omitted, the domain is derived from the configured server address.
     * Build() throws IggyException if this is set while TLS is disabled.
     *
     * @param domain TLS domain name.
     * @return Reference to this builder.
     * @throws IggyException if @p domain is empty.
     */
    Builder &WithTlsDomain(std::string domain);

    /**
     * @brief Sets the certificate-authority file used by TLS.
     *
     * When omitted, system root certificates are used. This setting has no
     * effect unless TLS is enabled. Build() throws IggyException if a path is
     * set while TLS is disabled.
     *
     * @param path Path to a PEM-encoded certificate-authority file.
     * @return Reference to this builder.
     * @throws IggyException if @p path is empty.
     */
    Builder &WithTlsCaFile(std::string path);

    /**
     * @brief Enables or disables TLS certificate validation.
     *
     * Certificate validation is enabled by default. Disabling it accepts
     * certificates without verifying their trust chain or server identity and
     * should be limited to controlled development environments. This setting
     * requires TLS; Build() throws IggyException if certificate validation is
     * configured while TLS is disabled.
     *
     * @param enabled Whether the server certificate is validated.
     * @return Reference to this builder.
     */
    Builder &WithTlsCertificateValidation(bool enabled = true);

    /**
     * @brief Enables TCP_NODELAY on the client socket.
     *
     * TCP_NODELAY disables Nagle's algorithm to reduce latency for small
     * writes, potentially increasing packet count. It is disabled by default.
     *
     * @return Reference to this builder.
     */
    Builder &WithNoDelay();

    /**
     * @brief Sets the rack, or zone, of this client.
     *
     * Reads that store no offset go to an in-sync replica in this rack, and
     * balanced sends prefer the partitions whose primary is in it. Name the
     * racks as the server's cluster.nodes entries do. Without it, every read
     * and send goes through the partition primaries.
     *
     * @param rack Rack or zone name.
     * @return Reference to this builder.
     * @throws IggyException if @p rack is empty or whitespace-only.
     */
    Builder &WithClientRack(std::string rack);

    /**
     * @brief Bounds active and retained mutations across this client session.
     *
     * Defaults are 256 operations and 64 MiB. Frozen headers and bodies count
     * toward the byte limit while an outstanding writer still holds them, even
     * after completion or abandonment. Build() validates that both limits fit
     * the platform's size type.
     *
     * @param max_operations Positive maximum number of active or retained mutations.
     * @param max_bytes Positive maximum number of frozen request bytes.
     * @return Reference to this builder.
     * @throws IggyException immediately if either limit is zero.
     */
    Builder &WithPendingOperations(std::uint64_t max_operations, std::uint64_t max_bytes);

    /**
     * @brief Builds an owning Iggy blocking client.
     *
     * Build() validates the TCP configuration and creates an independent
     * client. The builder is not consumed and may be reused. The returned
     * client is always disconnected; call IggyBlockingClient::Connect()
     * explicitly before using operations that require a connection.
     *
     * @return Configured client.
     * @throws IggyException if validation or client creation fails.
     */
    [[nodiscard]] IggyBlockingClient Build() const;

  private:
    std::string server_address_;
    ffi::AutoLoginKind auto_login_kind_{ffi::AutoLoginKind::Disabled};
    std::string auto_login_username_;
    std::string auto_login_password_;
    std::string personal_access_token_;
    std::optional<std::uint32_t> reconnection_max_retries_;
    std::optional<std::uint64_t> reconnection_interval_micros_;
    std::optional<std::uint64_t> reestablish_after_micros_;
    bool tls_enabled_{};
    std::string tls_domain_;
    std::string tls_ca_file_;
    std::optional<bool> tls_validate_certificate_;
    bool no_delay_{};
    std::string client_rack_;
    bool has_pending_operations_{};
    std::uint64_t pending_max_operations_{};
    std::uint64_t pending_max_bytes_{};
};

}  // namespace iggy
