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

#include "iggy.hpp"

#include <initializer_list>

namespace iggy {

namespace {

template <typename Enum>
Enum ClusterValue(const rust::String &value, std::initializer_list<std::pair<std::string_view, Enum>> choices) {
    const std::string_view text(value.data(), value.size());
    for (const auto &[name, result] : choices) {
        if (name == text) {
            return result;
        }
    }
    throw IggyException("Unknown cluster value: " + std::string(text));
}

ClusterGroupMovePhase GroupMovePhase(const rust::String &value) {
    return ClusterValue<ClusterGroupMovePhase>(value, {{"planned", ClusterGroupMovePhase::Planned},
                                                       {"staging", ClusterGroupMovePhase::Staging},
                                                       {"cut_committed", ClusterGroupMovePhase::CutCommitted},
                                                       {"confirmed", ClusterGroupMovePhase::Confirmed},
                                                       {"completed", ClusterGroupMovePhase::Completed},
                                                       {"abandoned", ClusterGroupMovePhase::Abandoned}});
}

std::optional<StreamEncryptionSource> EncryptionKeySourceFromFfi(bool has_source, ffi::StreamEncryptionSource source) {
    if (!has_source) {
        return std::nullopt;
    }
    return static_cast<StreamEncryptionSource>(source);
}

TopicType TopicTypeFromFfi(ffi::TopicType topic_type) {
    switch (topic_type) {
        case ffi::TopicType::Normal:
            return TopicType::Normal;
        case ffi::TopicType::Geo:
            return TopicType::Geo;
    }
    throw IggyException("Unknown topic type");
}

std::optional<GeoMode> GeoModeFromFfi(bool has_geo_mode, ffi::GeoMode geo_mode) {
    if (!has_geo_mode) {
        return std::nullopt;
    }
    switch (geo_mode) {
        case ffi::GeoMode::Geo:
            return GeoMode::Geo;
        case ffi::GeoMode::GeoTiered:
            return GeoMode::GeoTiered;
        case ffi::GeoMode::GeoLink:
            return GeoMode::GeoLink;
    }
    throw IggyException("Unknown geo mode");
}

std::optional<std::chrono::microseconds> GeoTopicDurationFromFfi(bool has_value, std::uint64_t micros) {
    if (!has_value) {
        return std::nullopt;
    }
    // The server takes any u64 for some of these durations. A value past the
    // signed microseconds range, over 292,000 years, reads as the longest.
    constexpr auto kLongest = static_cast<std::uint64_t>(std::chrono::microseconds::max().count());
    return std::chrono::microseconds(
        static_cast<std::chrono::microseconds::rep>(micros > kLongest ? kLongest : micros));
}

detail::GeoTopicDurations GeoTopicDurationsFromFfi(const ffi::GeoTopicDurations &durations) {
    return detail::GeoTopicDurations{
        GeoTopicDurationFromFfi(durations.has_fresh_upload_interval, durations.fresh_upload_interval_micros),
        GeoTopicDurationFromFfi(durations.has_consumer_offset_upload_interval,
                                durations.consumer_offset_upload_interval_micros),
        GeoTopicDurationFromFfi(durations.has_positions_publish_interval, durations.positions_publish_interval_micros),
        GeoTopicDurationFromFfi(durations.has_tombstone_grace, durations.tombstone_grace_micros),
        GeoTopicDurationFromFfi(durations.has_positions_resume_timeout, durations.positions_resume_timeout_micros),
        GeoTopicDurationFromFfi(durations.has_long_term_rewrite_max_interval,
                                durations.long_term_rewrite_max_interval_micros),
    };
}

std::optional<std::uint64_t> TopicReadCacheBytesFromFfi(bool has_value, std::uint64_t bytes) {
    if (!has_value) {
        return std::nullopt;
    }
    return bytes;
}

detail::TopicReadCache TopicReadCacheFromFfi(const ffi::TopicReadCache &read_cache) {
    return detail::TopicReadCache{
        TopicReadCacheBytesFromFfi(read_cache.has_read_cache_size, read_cache.read_cache_size),
        TopicReadCacheBytesFromFfi(read_cache.has_read_ahead, read_cache.read_ahead),
    };
}

std::optional<std::string> TextFromFfi(bool has_text, const rust::String &text) {
    if (!has_text) {
        return std::nullopt;
    }
    return std::string(text.data(), text.size());
}

std::vector<std::string> TextsFromFfi(const rust::Vec<rust::String> &texts) {
    std::vector<std::string> result;
    result.reserve(texts.size());
    for (const auto &text : texts) {
        result.emplace_back(text.data(), text.size());
    }
    return result;
}

// Bytes, not rust::String, so the bridge refuses text that is not UTF-8 with invalid_command.
rust::Vec<std::uint8_t> TextToFfiBytes(const std::string &text) {
    rust::Vec<std::uint8_t> bytes;
    bytes.reserve(text.size());
    for (const char character : text) {
        bytes.push_back(static_cast<std::uint8_t>(character));
    }
    return bytes;
}

}  // namespace

ClusterIdentity ClusterIdentity::FromFfi(ffi::ClusterIdentity value) {
    ClusterIdentity result{};
    result.name = std::string(value.name);
    if (value.has_geo_origin)
        result.geo_origin = std::string(value.geo_origin);
    if (value.has_cluster_uid)
        result.cluster_uid = absl::MakeUint128(value.cluster_uid_hi, value.cluster_uid_lo);
    return result;
}

ClusterMetadata ClusterMetadata::FromFfi(ffi::ClusterMetadata value) {
    ClusterMetadata result{};
    result.name = std::string(value.name);
    result.nodes.reserve(value.nodes.size());
    for (const auto &node : value.nodes) {
        result.nodes.push_back({node.replica_id, std::string(node.name), std::string(node.ip), node.endpoints.tcp,
                                node.endpoints.quic, node.endpoints.http, node.endpoints.websocket,
                                std::string(node.role), std::string(node.status)});
    }
    return result;
}

ClusterNodeEndpoint ClusterNodeEndpoint::FromFfi(ffi::ClusterNodeEndpoint value) {
    ClusterNodeEndpoint result{};
    result.name      = std::string(value.name);
    result.ip        = std::string(value.ip);
    result.tcp       = value.tcp;
    result.quic      = value.quic;
    result.http      = value.http;
    result.websocket = value.websocket;
    result.replica   = value.replica;
    return result;
}

ClusterObservation ClusterObservation::FromFfi(ffi::ClusterObservation value) {
    ClusterObservation result{};
    result.observer = value.observer;
    result.observer_role =
        ClusterValue<ClusterObserverRole>(value.observer_role, {{"unknown", ClusterObserverRole::Unknown},
                                                                {"primary", ClusterObserverRole::Primary},
                                                                {"backup", ClusterObserverRole::Backup},
                                                                {"learner", ClusterObserverRole::Learner}});
    result.metadata_view       = value.metadata_view;
    result.configuration_epoch = value.configuration_epoch;
    result.served_at           = value.served_at;
    return result;
}

MemberObservation MemberObservation::FromFfi(ffi::MemberObservation value) {
    MemberObservation result{};
    result.reachability =
        ClusterValue<ClusterReachability>(value.reachability, {{"unknown", ClusterReachability::Unknown},
                                                               {"reachable", ClusterReachability::Reachable},
                                                               {"unreachable", ClusterReachability::Unreachable}});
    result.ready = value.ready;
    if (!value.answer_age.empty()) {
        result.answer_age = value.answer_age[0];
    }
    return result;
}

ClusterMember ClusterMember::FromFfi(ffi::ClusterMember value) {
    ClusterMember result{};
    result.node_id  = value.node_id;
    result.endpoint = ClusterNodeEndpoint::FromFfi(std::move(value.endpoint));
    if (!value.rack.empty()) {
        result.rack = std::string(value.rack[0]);
    }
    result.intent = ClusterValue<ClusterMemberIntent>(
        value.intent, {{"voter", ClusterMemberIntent::Voter}, {"learner", ClusterMemberIntent::Learner}});
    result.committed_role =
        ClusterValue<ClusterCommittedRole>(value.committed_role, {{"none", ClusterCommittedRole::None},
                                                                  {"voter", ClusterCommittedRole::Voter},
                                                                  {"learner", ClusterCommittedRole::Learner}});
    result.storage_incarnation = std::string(value.storage_incarnation);
    result.observation         = MemberObservation::FromFfi(std::move(value.observation));
    return result;
}

ClusterMemberPage ClusterMemberPage::FromFfi(ffi::ClusterMemberPage value) {
    ClusterMemberPage result{};
    result.items.reserve(value.items.size());
    for (auto &item : value.items) {
        result.items.push_back(ClusterMember::FromFfi(std::move(item)));
    }
    if (!value.next.empty()) {
        result.next = std::string(value.next[0]);
    }
    return result;
}

ClusterMembers ClusterMembers::FromFfi(ffi::ClusterMembers value) {
    ClusterMembers result{};
    result.cluster_id  = std::string(value.cluster_id);
    result.revision    = value.revision;
    result.observation = ClusterObservation::FromFfi(std::move(value.observation));
    if (!value.active_operation.empty()) {
        result.active_operation = value.active_operation[0];
    }
    result.members = ClusterMemberPage::FromFfi(std::move(value.members));
    return result;
}

ClusterActivationBlocker ClusterActivationBlocker::FromFfi(ffi::ClusterActivationBlocker value) {
    ClusterActivationBlocker result{};
    result.reason = ClusterValue<ClusterActivationBlockerReason>(
        value.reason, {{"readiness", ClusterActivationBlockerReason::Readiness},
                       {"durable_crossing", ClusterActivationBlockerReason::DurableCrossing}});
    result.namespace_id        = value.namespace_id;
    result.incarnation         = value.incarnation;
    result.configuration_epoch = value.configuration_epoch;
    result.node_id             = value.node_id;
    result.storage_incarnation = std::string(value.storage_incarnation);
    return result;
}

ClusterActivationStatus ClusterActivationStatus::FromFfi(ffi::ClusterActivationStatus value) {
    ClusterActivationStatus result{};
    result.source_level      = value.source_level;
    result.target_level      = value.target_level;
    result.groups_total      = value.groups_total;
    result.groups_crossed    = value.groups_crossed;
    result.used_entries      = value.used_entries;
    result.reserved_entries  = value.reserved_entries;
    result.remaining_entries = value.remaining_entries;
    result.used_bytes        = value.used_bytes;
    result.reserved_bytes    = value.reserved_bytes;
    result.remaining_bytes   = value.remaining_bytes;
    if (!value.blocker.empty()) {
        result.blocker = ClusterActivationBlocker::FromFfi(std::move(value.blocker[0]));
    }
    return result;
}

ClusterNodeStop ClusterNodeStop::FromFfi(ffi::ClusterNodeStop value) {
    ClusterNodeStop result{};
    result.kind = ClusterValue<ClusterNodeStopKind>(
        value.kind, {{"removed", ClusterNodeStopKind::Removed}, {"assessed", ClusterNodeStopKind::Assessed}});
    result.node_id     = value.node_id;
    result.incarnation = std::string(value.incarnation);
    result.decided_op  = value.decided_op;
    result.safe        = value.safe;
    result.primaries   = value.primaries;
    result.revision    = value.revision;
    return result;
}

ClusterPlacementStatus ClusterPlacementStatus::FromFfi(ffi::ClusterPlacementStatus value) {
    ClusterPlacementStatus result{};
    result.phase = ClusterValue<ClusterPlacementPhase>(
        value.phase, {{"awaiting_metadata_membership", ClusterPlacementPhase::AwaitingMetadataMembership},
                      {"moving", ClusterPlacementPhase::Moving},
                      {"completed", ClusterPlacementPhase::Completed},
                      {"cancelled", ClusterPlacementPhase::Cancelled},
                      {"maintaining", ClusterPlacementPhase::Maintaining}});
    result.operation_revision = value.operation_revision;
    result.subject_nodes.reserve(value.subject_nodes.size());
    for (auto &item : value.subject_nodes) {
        result.subject_nodes.push_back(item);
    }
    result.awaiting_voters.reserve(value.awaiting_voters.size());
    for (auto &item : value.awaiting_voters) {
        result.awaiting_voters.push_back(item);
    }
    result.groups_remaining = value.groups_remaining;
    result.moves_in_flight  = value.moves_in_flight;
    result.moves_started    = value.moves_started;
    result.moves_completed  = value.moves_completed;
    result.moves_abandoned  = value.moves_abandoned;
    result.last_progress_op = value.last_progress_op;
    if (!value.blocked_group.empty()) {
        result.blocked_group = value.blocked_group[0];
    }
    if (!value.blocked_node.empty()) {
        result.blocked_node = value.blocked_node[0];
    }
    result.choices.reserve(value.choices.size());
    for (auto &item : value.choices) {
        result.choices.push_back(
            ClusterValue<ClusterOperationChoice>(item, {{"cancel", ClusterOperationChoice::Cancel},
                                                        {"wait", ClusterOperationChoice::Wait},
                                                        {"add_node", ClusterOperationChoice::AddNode},
                                                        {"restore_node", ClusterOperationChoice::RestoreNode}}));
    }
    result.cancellable = value.cancellable;
    if (!value.stop.empty()) {
        result.stop = ClusterNodeStop::FromFfi(std::move(value.stop[0]));
    }
    return result;
}

ClusterMetadataTransition ClusterMetadataTransition::FromFfi(ffi::ClusterMetadataTransition value) {
    ClusterMetadataTransition result{};
    result.phase        = GroupMovePhase(value.phase);
    result.target_epoch = value.target_epoch;
    result.source_voters.reserve(value.source_voters.size());
    for (auto &item : value.source_voters) {
        result.source_voters.push_back(item);
    }
    result.target_voters.reserve(value.target_voters.size());
    for (auto &item : value.target_voters) {
        result.target_voters.push_back(item);
    }
    result.primary_node = value.primary_node;
    result.staged_nodes.reserve(value.staged_nodes.size());
    for (auto &item : value.staged_nodes) {
        result.staged_nodes.push_back(item);
    }
    result.cut_op     = value.cut_op;
    result.confirm_op = value.confirm_op;
    return result;
}

ClusterStoreBlocker ClusterStoreBlocker::FromFfi(ffi::ClusterStoreBlocker value) {
    ClusterStoreBlocker result{};
    result.node   = value.node;
    result.reason = ClusterValue<ClusterStoreBlockerReason>(
        value.reason, {{"unverified_root", ClusterStoreBlockerReason::UnverifiedRoot},
                       {"unreadable_segment", ClusterStoreBlockerReason::UnreadableSegment}});
    if (!value.start_offset.empty()) {
        result.start_offset = value.start_offset[0];
    }
    return result;
}

ClusterGroupMovement ClusterGroupMovement::FromFfi(ffi::ClusterGroupMovement value) {
    ClusterGroupMovement result{};
    result.phase        = GroupMovePhase(value.phase);
    result.operation_id = value.operation_id;
    result.target_epoch = value.target_epoch;
    result.target_nodes.reserve(value.target_nodes.size());
    for (auto &item : value.target_nodes) {
        result.target_nodes.push_back(item);
    }
    if (!value.primary_node.empty()) {
        result.primary_node = value.primary_node[0];
    }
    result.cut_op           = value.cut_op;
    result.confirm_op       = value.confirm_op;
    result.witnesses_needed = value.witnesses_needed;
    result.witnesses_present.reserve(value.witnesses_present.size());
    for (auto &item : value.witnesses_present) {
        result.witnesses_present.push_back(item);
    }
    result.missing_nodes.reserve(value.missing_nodes.size());
    for (auto &item : value.missing_nodes) {
        result.missing_nodes.push_back(item);
    }
    result.released_nodes.reserve(value.released_nodes.size());
    for (auto &item : value.released_nodes) {
        result.released_nodes.push_back(item);
    }
    if (!value.store_blocker.empty()) {
        result.store_blocker = ClusterStoreBlocker::FromFfi(std::move(value.store_blocker[0]));
    }
    return result;
}

ClusterGroupActivation ClusterGroupActivation::FromFfi(ffi::ClusterGroupActivation value) {
    ClusterGroupActivation result{};
    result.barrier_op = value.barrier_op;
    result.crossed    = value.crossed;
    return result;
}

ClusterGroupProgress ClusterGroupProgress::FromFfi(ffi::ClusterGroupProgress value) {
    ClusterGroupProgress result{};
    result.namespace_id     = value.namespace_id;
    result.created_revision = value.created_revision;
    result.view             = value.view;
    result.commit           = value.commit;
    result.age              = value.age;
    result.stale            = value.stale;
    if (!value.movement.empty()) {
        result.movement = ClusterGroupMovement::FromFfi(std::move(value.movement[0]));
    }
    if (!value.activation.empty()) {
        result.activation = ClusterGroupActivation::FromFfi(std::move(value.activation[0]));
    }
    return result;
}

ClusterGroupPage ClusterGroupPage::FromFfi(ffi::ClusterGroupPage value) {
    ClusterGroupPage result{};
    result.items.reserve(value.items.size());
    for (auto &item : value.items) {
        result.items.push_back(ClusterGroupProgress::FromFfi(std::move(item)));
    }
    if (!value.next.empty()) {
        result.next = std::string(value.next[0]);
    }
    return result;
}

ClusterOperation ClusterOperation::FromFfi(ffi::ClusterOperation value) {
    ClusterOperation result{};
    result.operation_id = value.operation_id;
    result.request_id   = std::string(value.request_id);
    result.kind         = ClusterValue<ClusterOperationKind>(value.kind,
                                                             {{"admission", ClusterOperationKind::Admission},
                                                              {"partition_move", ClusterOperationKind::PartitionMove},
                                                              {"evacuation", ClusterOperationKind::Evacuation},
                                                              {"redistribution", ClusterOperationKind::Redistribution},
                                                              {"replacement", ClusterOperationKind::Replacement},
                                                              {"maintenance", ClusterOperationKind::Maintenance},
                                                              {"metadata_membership", ClusterOperationKind::MetadataMembership},
                                                              {"release_activation", ClusterOperationKind::ReleaseActivation}});
    result.state        = ClusterValue<ClusterOperationState>(value.state, {{"pending", ClusterOperationState::Pending},
                                                                            {"bound", ClusterOperationState::Bound},
                                                                            {"cancelled", ClusterOperationState::Cancelled},
                                                                            {"expired", ClusterOperationState::Expired},
                                                                            {"in_progress", ClusterOperationState::InProgress},
                                                                            {"completed", ClusterOperationState::Completed},
                                                                            {"abandoned", ClusterOperationState::Abandoned}});
    result.revision     = value.revision;
    result.node_id      = value.node_id;
    result.created_at   = value.created_at;
    result.expires_at   = value.expires_at;
    result.updated_op   = value.updated_op;
    result.bound_incarnation = std::string(value.bound_incarnation);
    result.blocker           = ClusterValue<ClusterOperationBlocker>(
        value.blocker, {{"none", ClusterOperationBlocker::None},
                                  {"awaiting_joiner", ClusterOperationBlocker::AwaitingJoiner},
                                  {"expired", ClusterOperationBlocker::Expired},
                                  {"no_eligible_destination", ClusterOperationBlocker::NoEligibleDestination},
                                  {"failure_budget", ClusterOperationBlocker::FailureBudget},
                                  {"group_busy", ClusterOperationBlocker::GroupBusy},
                                  {"awaiting_metadata_membership", ClusterOperationBlocker::AwaitingMetadataMembership},
                                  {"awaiting_moves", ClusterOperationBlocker::AwaitingMoves},
                                  {"storage_unknown", ClusterOperationBlocker::StorageUnknown},
                                  {"history_full", ClusterOperationBlocker::HistoryFull},
                                  {"primary_duties", ClusterOperationBlocker::PrimaryDuties},
                                  {"unavailable_voter", ClusterOperationBlocker::UnavailableVoter},
                                  {"rack_loss", ClusterOperationBlocker::RackLoss},
                                  {"unique_repair_source", ClusterOperationBlocker::UniqueRepairSource},
                                  {"store_duty", ClusterOperationBlocker::StoreDuty},
                                  {"configuration_epoch_exhausted", ClusterOperationBlocker::ConfigurationEpochExhausted}});
    result.observation = ClusterObservation::FromFfi(std::move(value.observation));
    if (!value.placement.empty()) {
        result.placement = ClusterPlacementStatus::FromFfi(std::move(value.placement[0]));
    }
    if (!value.metadata.empty()) {
        result.metadata = ClusterMetadataTransition::FromFfi(std::move(value.metadata[0]));
    }
    if (!value.activation.empty()) {
        result.activation = ClusterActivationStatus::FromFfi(std::move(value.activation[0]));
    }
    result.groups = ClusterGroupPage::FromFfi(std::move(value.groups));
    return result;
}

ClusterMutation ClusterMutation::FromFfi(ffi::ClusterMutation value) {
    ClusterMutation result{};
    result.operation_id = value.operation_id;
    result.revision     = value.revision;
    result.node_id      = value.node_id;
    result.existing     = value.existing;
    return result;
}

ffi::AdmitClusterNode AdmitClusterNode::ToFfi() const {
    ffi::AdmitClusterNode result{};
    result.request_id        = rust::String(request_id);
    result.expected_revision = expected_revision;
    if (requested_slot) {
        result.requested_slot.push_back(*requested_slot);
    }
    result.endpoint = endpoint.ToFfi();
    if (rack) {
        result.rack.push_back(rust::String(*rack));
    }
    result.grant_verifier = rust::String(grant_verifier);
    result.expires_at     = expires_at;
    return result;
}

ffi::CancelClusterOperation CancelClusterOperation::ToFfi() const {
    ffi::CancelClusterOperation result{};
    result.request_id        = rust::String(request_id);
    result.expected_revision = expected_revision;
    result.operation_id      = operation_id;
    return result;
}

ffi::MoveClusterPartition MoveClusterPartition::ToFfi() const {
    ffi::MoveClusterPartition result{};
    result.request_id        = rust::String(request_id);
    result.expected_revision = expected_revision;
    result.stream_id         = stream_id;
    result.topic_id          = topic_id;
    result.partition_id      = partition_id;
    result.target_nodes.reserve(target_nodes.size());
    for (const auto item : target_nodes) {
        result.target_nodes.push_back(item);
    }
    result.primary_node = primary_node;
    return result;
}

ffi::EvacuateClusterNode EvacuateClusterNode::ToFfi() const {
    ffi::EvacuateClusterNode result{};
    result.request_id        = rust::String(request_id);
    result.expected_revision = expected_revision;
    result.node_id           = node_id;
    return result;
}

ffi::RedistributeClusterNodes RedistributeClusterNodes::ToFfi() const {
    ffi::RedistributeClusterNodes result{};
    result.request_id        = rust::String(request_id);
    result.expected_revision = expected_revision;
    result.node_ids.reserve(node_ids.size());
    for (const auto item : node_ids) {
        result.node_ids.push_back(item);
    }
    return result;
}

ffi::ReplaceClusterNode ReplaceClusterNode::ToFfi() const {
    ffi::ReplaceClusterNode result{};
    result.request_id        = rust::String(request_id);
    result.expected_revision = expected_revision;
    result.node_id           = node_id;
    result.spare_node_id     = spare_node_id;
    return result;
}

ffi::MaintainClusterNode MaintainClusterNode::ToFfi() const {
    ffi::MaintainClusterNode result{};
    result.request_id        = rust::String(request_id);
    result.expected_revision = expected_revision;
    result.node_id           = node_id;
    return result;
}

ffi::PromoteMetadataVoters PromoteMetadataVoters::ToFfi() const {
    ffi::PromoteMetadataVoters result{};
    result.request_id        = rust::String(request_id);
    result.expected_revision = expected_revision;
    result.nodes.reserve(nodes.size());
    for (const auto item : nodes) {
        result.nodes.push_back(item);
    }
    result.primary_node = primary_node;
    return result;
}

ffi::RemoveMetadataVoter RemoveMetadataVoter::ToFfi() const {
    ffi::RemoveMetadataVoter result{};
    result.request_id        = rust::String(request_id);
    result.expected_revision = expected_revision;
    result.node              = node;
    result.primary_node      = primary_node;
    return result;
}

ffi::ActivateRelease ActivateRelease::ToFfi() const {
    ffi::ActivateRelease result{};
    result.request_id        = rust::String(request_id);
    result.expected_revision = expected_revision;
    result.source_level      = source_level;
    result.target_level      = target_level;
    return result;
}

ffi::ClusterOperationSelector ClusterOperationSelector::ToFfi() const {
    ffi::ClusterOperationSelector result{};
    switch (kind_) {
        case Kind::Active:
            result.kind = "active";
            break;
        case Kind::Operation:
            result.kind         = "operation";
            result.operation_id = operation_id_;
            break;
        case Kind::Request:
            result.kind       = "request";
            result.request_id = rust::String(request_id_);
            break;
    }
    return result;
}

ffi::ClusterNodeEndpoint ClusterNodeEndpoint::ToFfi() const {
    ffi::ClusterNodeEndpoint result{};
    result.name      = rust::String(name);
    result.ip        = rust::String(ip);
    result.tcp       = tcp;
    result.quic      = quic;
    result.http      = http;
    result.websocket = websocket;
    result.replica   = replica;
    return result;
}

ConnectionInfo ConnectionInfo::FromFfi(ffi::ConnectionInfo info) {
    return ConnectionInfo(std::string(info.protocol), std::string(info.server_address));
}

LoginInfo LoginInfo::FromFfi(ffi::LoginInfo login_info) {
    std::optional<std::string> access_token;
    std::optional<std::uint64_t> access_token_expiry;
    if (login_info.has_access_token) {
        access_token.emplace(login_info.access_token.c_str(), login_info.access_token.size());
        access_token_expiry = login_info.access_token_expiry;
    }

    return LoginInfo(login_info.user_id, std::move(access_token), access_token_expiry);
}

ffi::GlobalPermissions GlobalPermissions::ToFfi() const {
    ffi::GlobalPermissions permissions{};
    permissions.manage_servers = manage_servers_;
    permissions.read_servers   = read_servers_;
    permissions.manage_users   = manage_users_;
    permissions.read_users     = read_users_;
    permissions.manage_streams = manage_streams_;
    permissions.read_streams   = read_streams_;
    permissions.manage_topics  = manage_topics_;
    permissions.read_topics    = read_topics_;
    permissions.poll_messages  = poll_messages_;
    permissions.send_messages  = send_messages_;
    return permissions;
}

GlobalPermissions GlobalPermissions::FromFfi(ffi::GlobalPermissions permissions) {
    GlobalPermissions result;
    result.manage_servers_ = permissions.manage_servers;
    result.read_servers_   = permissions.read_servers;
    result.manage_users_   = permissions.manage_users;
    result.read_users_     = permissions.read_users;
    result.manage_streams_ = permissions.manage_streams;
    result.read_streams_   = permissions.read_streams;
    result.manage_topics_  = permissions.manage_topics;
    result.read_topics_    = permissions.read_topics;
    result.poll_messages_  = permissions.poll_messages;
    result.send_messages_  = permissions.send_messages;
    return result;
}

ffi::TopicPermissions TopicPermissions::ToFfi() const {
    ffi::TopicPermissions permissions{};
    permissions.manage_topic  = manage_topic_;
    permissions.read_topic    = read_topic_;
    permissions.poll_messages = poll_messages_;
    permissions.send_messages = send_messages_;
    return permissions;
}

TopicPermissions TopicPermissions::FromFfi(ffi::TopicPermissions permissions) {
    TopicPermissions result;
    result.manage_topic_  = permissions.manage_topic;
    result.read_topic_    = permissions.read_topic;
    result.poll_messages_ = permissions.poll_messages;
    result.send_messages_ = permissions.send_messages;
    return result;
}

ffi::StreamPermissions StreamPermissions::ToFfi() const {
    ffi::StreamPermissions permissions{};
    permissions.manage_stream = manage_stream_;
    permissions.read_stream   = read_stream_;
    permissions.manage_topics = manage_topics_;
    permissions.read_topics   = read_topics_;
    permissions.poll_messages = poll_messages_;
    permissions.send_messages = send_messages_;
    permissions.topics.reserve(topics_.size());
    for (const auto &[topic_id, topic_permissions] : topics_) {
        ffi::TopicPermissionEntry entry{};
        entry.topic_id    = topic_id;
        entry.permissions = topic_permissions.ToFfi();
        permissions.topics.push_back(entry);
    }
    return permissions;
}

StreamPermissions StreamPermissions::FromFfi(const ffi::StreamPermissions &permissions) {
    StreamPermissions result;
    result.manage_stream_ = permissions.manage_stream;
    result.read_stream_   = permissions.read_stream;
    result.manage_topics_ = permissions.manage_topics;
    result.read_topics_   = permissions.read_topics;
    result.poll_messages_ = permissions.poll_messages;
    result.send_messages_ = permissions.send_messages;
    for (const auto &entry : permissions.topics) {
        result.topics_.insert_or_assign(entry.topic_id, TopicPermissions::FromFfi(entry.permissions));
    }
    return result;
}

ffi::Permissions Permissions::ToFfi() const {
    ffi::Permissions permissions{};
    permissions.global = global_.ToFfi();
    permissions.streams.reserve(streams_.size());
    for (const auto &[stream_id, stream_permissions] : streams_) {
        ffi::StreamPermissionEntry entry{};
        entry.stream_id   = stream_id;
        entry.permissions = stream_permissions.ToFfi();
        permissions.streams.push_back(std::move(entry));
    }
    return permissions;
}

Permissions Permissions::FromFfi(const ffi::Permissions &permissions) {
    Permissions result;
    result.global_ = GlobalPermissions::FromFfi(permissions.global);
    for (const auto &entry : permissions.streams) {
        result.streams_.insert_or_assign(entry.stream_id, StreamPermissions::FromFfi(entry.permissions));
    }
    return result;
}

PersonalAccessTokenInfo PersonalAccessTokenInfo::FromFfi(ffi::PersonalAccessTokenInfo token) {
    std::optional<std::uint64_t> expires_at;
    if (token.has_expiry) {
        expires_at = token.expiry;
    }
    return PersonalAccessTokenInfo(std::string(token.name.data(), token.name.size()), expires_at);
}

UserInfo UserInfo::FromFfi(ffi::UserInfo user) {
    return UserInfo(user.id, user.created_at, static_cast<UserStatus>(user.status),
                    std::string(user.username.c_str(), user.username.size()),
                    ResourceOptions::FromFfi(std::move(user.options), std::move(user.derived_options)));
}

UserInfoDetails UserInfoDetails::FromFfi(ffi::UserInfoDetails user) {
    std::optional<::iggy::Permissions> permissions;
    if (user.has_permissions) {
        permissions = ::iggy::Permissions::FromFfi(user.permissions);
    }
    return UserInfoDetails(user.id, user.created_at, static_cast<UserStatus>(user.status),
                           std::string(user.username.c_str(), user.username.size()), std::move(permissions),
                           ResourceOptions::FromFfi(std::move(user.options), std::move(user.derived_options)));
}

ffi::Identifier Identifier::ToFfi() const {
    ffi::Identifier identifier{};
    if (kind_ == Kind::Numeric) {
        identifier.set_numeric(std::get<std::uint32_t>(value_));
    } else {
        identifier.set_string(std::get<std::string>(value_));
    }
    return identifier;
}

ConsumerOffsetInfo ConsumerOffsetInfo::FromFfi(ffi::ConsumerOffsetInfo offset) {
    return ConsumerOffsetInfo(offset.partition_id, offset.current_offset, offset.stored_offset);
}

HeaderField HeaderField::FromFfi(ffi::HeaderField field) {
    return HeaderField(static_cast<HeaderKind>(field.kind),
                       std::vector<std::uint8_t>(field.value.begin(), field.value.end()));
}

HeaderEntry HeaderEntry::FromFfi(ffi::HeaderEntry entry) {
    return HeaderEntry(HeaderField::FromFfi(std::move(entry.key)), HeaderField::FromFfi(std::move(entry.value)));
}

ffi::IggyMessageToSend IggyMessageToSend::ToFfi() const {
    ffi::IggyMessageToSend ffi_message;
    ffi_message.id_lo = absl::Uint128Low64(id_);
    ffi_message.id_hi = absl::Uint128High64(id_);
    ffi_message.payload.reserve(payload_.size());
    for (const auto byte : payload_) {
        ffi_message.payload.push_back(byte);
    }
    ffi_message.user_headers.reserve(user_headers_.size());
    for (const auto &entry : user_headers_) {
        const auto &key   = entry.Key();
        const auto &value = entry.Value();
        ffi::HeaderEntry ffi_entry;
        ffi_entry.key.kind = static_cast<std::uint8_t>(key.Kind());
        ffi_entry.key.value.reserve(key.Value().size());
        for (const auto byte : key.Value()) {
            ffi_entry.key.value.push_back(byte);
        }
        ffi_entry.value.kind = static_cast<std::uint8_t>(value.Kind());
        ffi_entry.value.value.reserve(value.Value().size());
        for (const auto byte : value.Value()) {
            ffi_entry.value.value.push_back(byte);
        }
        ffi_message.user_headers.push_back(std::move(ffi_entry));
    }
    return ffi_message;
}

IggyMessagePolled IggyMessagePolled::FromFfi(ffi::IggyMessagePolled message) {
    std::vector<HeaderEntry> user_headers;
    user_headers.reserve(message.user_headers.size());
    for (auto &entry : message.user_headers) {
        user_headers.push_back(HeaderEntry::FromFfi(std::move(entry)));
    }

    return IggyMessagePolled(
        message.checksum, absl::MakeUint128(message.id_hi, message.id_lo), message.offset, message.timestamp,
        message.origin_timestamp, message.user_headers_length, message.payload_length, message.reserved,
        std::vector<std::uint8_t>(message.payload.begin(), message.payload.end()), std::move(user_headers));
}

ResourceOptions ResourceOptions::FromFfi(rust::Vec<ffi::HeaderEntry> explicit_entries,
                                         rust::Vec<ffi::HeaderEntry> derived_entries) {
    std::map<std::string, HeaderField> explicit_options;
    for (auto &entry : explicit_entries) {
        HeaderEntry header_entry = HeaderEntry::FromFfi(std::move(entry));
        const auto &key_bytes    = header_entry.Key().Value();
        std::string key(key_bytes.begin(), key_bytes.end());
        explicit_options.emplace(std::move(key), std::move(header_entry.value_));
    }
    std::map<std::string, HeaderField> derived_options;
    for (auto &entry : derived_entries) {
        HeaderEntry header_entry = HeaderEntry::FromFfi(std::move(entry));
        const auto &key_bytes    = header_entry.Key().Value();
        std::string key(key_bytes.begin(), key_bytes.end());
        derived_options.emplace(std::move(key), std::move(header_entry.value_));
    }
    return ResourceOptions(std::move(explicit_options), std::move(derived_options));
}

Topic Topic::FromFfi(ffi::Topic topic) {
    return Topic(
        topic.id, topic.created_at, std::string(topic.name.c_str(), topic.name.size()), topic.size_bytes,
        topic.message_expiry, std::string(topic.compression_algorithm.c_str(), topic.compression_algorithm.size()),
        topic.max_topic_size, TopicTypeFromFfi(topic.topic_type), GeoModeFromFfi(topic.has_geo_mode, topic.geo_mode),
        GeoTopicDurationsFromFfi(topic.geo_durations), TopicReadCacheFromFfi(topic.read_cache), topic.messages_count,
        topic.partitions_count, ResourceOptions::FromFfi(std::move(topic.options), std::move(topic.derived_options)));
}

PartitionContext PartitionContext::FromFfi(ffi::PartitionContext context) {
    return PartitionContext(context.incarnation, context.owner_generation, context.metadata_op);
}

Partition Partition::FromFfi(ffi::Partition partition) {
    return Partition(partition.id, partition.created_at, partition.segments_count, partition.current_offset,
                     partition.size_bytes, partition.messages_count, PartitionContext::FromFfi(partition.context),
                     std::vector<std::uint8_t>(partition.members.begin(), partition.members.end()),
                     std::vector<std::uint8_t>(partition.in_sync_members.begin(), partition.in_sync_members.end()));
}

TopicDetails TopicDetails::FromFfi(ffi::TopicDetails topic) {
    std::vector<Partition> partitions;
    partitions.reserve(topic.partitions.size());
    for (auto &partition : topic.partitions) {
        partitions.push_back(Partition::FromFfi(partition));
    }

    return TopicDetails(
        topic.id, topic.created_at, std::string(topic.name.c_str(), topic.name.size()), topic.size_bytes,
        topic.message_expiry, std::string(topic.compression_algorithm.c_str(), topic.compression_algorithm.size()),
        topic.max_topic_size, TopicTypeFromFfi(topic.topic_type), GeoModeFromFfi(topic.has_geo_mode, topic.geo_mode),
        GeoTopicDurationsFromFfi(topic.geo_durations), TopicReadCacheFromFfi(topic.read_cache), topic.messages_count,
        topic.partitions_count, std::move(partitions),
        ResourceOptions::FromFfi(std::move(topic.options), std::move(topic.derived_options)));
}

StreamDetails StreamDetails::FromFfi(ffi::StreamDetails stream) {
    std::vector<Topic> topics;
    topics.reserve(stream.topics.size());
    for (auto &topic : stream.topics) {
        topics.push_back(Topic::FromFfi(std::move(topic)));
    }

    return StreamDetails(stream.id, stream.created_at, std::string(stream.name.c_str(), stream.name.size()),
                         stream.size_bytes, stream.messages_count, stream.topics_count, std::move(topics),
                         ResourceOptions::FromFfi(std::move(stream.options), std::move(stream.derived_options)),
                         EncryptionKeySourceFromFfi(stream.has_encryption_key_source, stream.encryption_key_source),
                         TextFromFfi(stream.has_encryption_key_fingerprint, stream.encryption_key_fingerprint),
                         TextsFromFfi(stream.encryption_kek_fingerprints),
                         TextFromFfi(stream.has_shadow_origin, stream.shadow_origin));
}

Stream Stream::FromFfi(ffi::Stream stream) {
    return Stream(stream.id, stream.created_at, std::string(stream.name.c_str(), stream.name.size()), stream.size_bytes,
                  stream.messages_count, stream.topics_count,
                  ResourceOptions::FromFfi(std::move(stream.options), std::move(stream.derived_options)),
                  EncryptionKeySourceFromFfi(stream.has_encryption_key_source, stream.encryption_key_source),
                  TextFromFfi(stream.has_encryption_key_fingerprint, stream.encryption_key_fingerprint),
                  TextsFromFfi(stream.encryption_kek_fingerprints),
                  TextFromFfi(stream.has_shadow_origin, stream.shadow_origin));
}

OptionSpec OptionSpec::FromFfi(ffi::OptionSpec spec) {
    return OptionSpec(std::string(spec.key.c_str(), spec.key.size()), static_cast<HeaderKind>(spec.kind),
                      std::vector<std::uint8_t>(spec.default_value.begin(), spec.default_value.end()),
                      std::string(spec.description.c_str(), spec.description.size()), spec.updatable, spec.resettable,
                      spec.secret, spec.read_only, spec.critical);
}

ConsumerGroupMember ConsumerGroupMember::FromFfi(ffi::ConsumerGroupMember member) {
    return ConsumerGroupMember(member.id, member.partitions_count,
                               std::vector<std::uint32_t>(member.partitions.begin(), member.partitions.end()));
}

ConsumerGroup ConsumerGroup::FromFfi(ffi::ConsumerGroup group) {
    return ConsumerGroup(group.id, std::string(group.name.c_str(), group.name.size()), group.partitions_count,
                         group.members_count);
}

ConsumerGroupDetails ConsumerGroupDetails::FromFfi(ffi::ConsumerGroupDetails group) {
    std::vector<ConsumerGroupMember> members;
    members.reserve(group.members.size());
    for (auto &member : group.members) {
        members.push_back(ConsumerGroupMember::FromFfi(std::move(member)));
    }

    return ConsumerGroupDetails(group.id, std::string(group.name.c_str(), group.name.size()), group.partitions_count,
                                group.members_count, std::move(members));
}

ConsumerGroupInfo ConsumerGroupInfo::FromFfi(ffi::ConsumerGroupInfo info) {
    return ConsumerGroupInfo(info.stream_id, info.topic_id, info.group_id);
}

ClientInfo ClientInfo::FromFfi(ffi::ClientInfo info) {
    std::optional<std::uint32_t> user_id;
    if (info.has_user_id) {
        user_id = info.user_id;
    }
    return ClientInfo(info.client_id, user_id, std::string(info.address.c_str(), info.address.size()),
                      std::string(info.transport.c_str(), info.transport.size()), info.consumer_groups_count);
}

ClientInfoDetails ClientInfoDetails::FromFfi(ffi::ClientInfoDetails info) {
    std::optional<std::uint32_t> user_id;
    if (info.has_user_id) {
        user_id = info.user_id;
    }
    std::vector<ConsumerGroupInfo> consumer_groups;
    consumer_groups.reserve(info.consumer_groups.size());
    for (auto &group : info.consumer_groups) {
        consumer_groups.push_back(ConsumerGroupInfo::FromFfi(group));
    }
    return ClientInfoDetails(info.client_id, user_id, std::string(info.address.c_str(), info.address.size()),
                             std::string(info.transport.c_str(), info.transport.size()), info.consumer_groups_count,
                             std::move(consumer_groups));
}

CacheMetricEntry CacheMetricEntry::FromFfi(ffi::CacheMetricEntry entry) {
    return CacheMetricEntry(entry.stream_id, entry.topic_id, entry.partition_id, entry.hits, entry.misses,
                            entry.hit_ratio);
}

Stats Stats::FromFfi(ffi::Stats stats) {
    std::optional<std::uint32_t> server_semver;
    if (stats.has_server_semver) {
        server_semver = stats.iggy_server_semver;
    }
    std::vector<CacheMetricEntry> cache_metrics;
    cache_metrics.reserve(stats.cache_metrics.size());
    for (auto &entry : stats.cache_metrics) {
        cache_metrics.push_back(CacheMetricEntry::FromFfi(entry));
    }
    return Stats(stats.process_id, stats.cpu_usage, stats.total_cpu_usage, stats.memory_usage, stats.total_memory,
                 stats.available_memory, stats.run_time_micros, stats.start_time_epoch_micros, stats.read_bytes,
                 stats.written_bytes, stats.messages_size_bytes, stats.streams_count, stats.topics_count,
                 stats.partitions_count, stats.segments_count, stats.messages_count, stats.clients_count,
                 stats.consumer_groups_count, std::string(stats.hostname.c_str(), stats.hostname.size()),
                 std::string(stats.os_name.c_str(), stats.os_name.size()),
                 std::string(stats.os_version.c_str(), stats.os_version.size()),
                 std::string(stats.kernel_version.c_str(), stats.kernel_version.size()),
                 std::string(stats.iggy_server_version.c_str(), stats.iggy_server_version.size()), server_semver,
                 std::move(cache_metrics), stats.threads_count, stats.free_disk_space, stats.total_disk_space,
                 stats.open_files_count, stats.open_files_limit);
}

MetadataChangeCursor MetadataChangeCursor::FromFfi(ffi::MetadataChangeCursor cursor) {
    MetadataChangeCursor result;
    result.log_id_   = absl::MakeUint128(cursor.log_id_hi, cursor.log_id_lo);
    result.op_       = cursor.op;
    result.checksum_ = absl::MakeUint128(cursor.checksum_hi, cursor.checksum_lo);
    result.ordinal_  = cursor.ordinal;
    result.text_     = std::string(cursor.text.data(), cursor.text.size());
    return result;
}

MetadataCurrentPageToken MetadataCurrentPageToken::FromFfi(ffi::MetadataCurrentPageToken token) {
    MetadataCurrentPageToken result;
    result.text_          = std::string(token.text.data(), token.text.size());
    result.anchor_        = MetadataChangeCursor::FromFfi(std::move(token.anchor));
    result.required_head_ = token.required_head;
    result.groups_mask_   = token.groups_mask;
    result.last_group_    = static_cast<MetadataChangeGroup>(token.last_group);
    result.last_key_.assign(token.last_key.begin(), token.last_key.end());
    return result;
}

ffi::MetadataChangesQuery MetadataChangesQuery::ToFfi() const {
    ffi::MetadataChangesQuery query{};
    query.start = static_cast<ffi::MetadataChangeStart>(start_);
    if (cursor_) {
        query.cursor = cursor_->ToString();
    }
    if (page_token_) {
        query.page_token = page_token_->ToString();
    }
    query.groups.reserve(groups_.size());
    for (const auto group : groups_) {
        query.groups.push_back(static_cast<std::uint8_t>(group));
    }
    query.has_since = since_.has_value();
    query.since     = since_.value_or(0);
    query.has_until = until_.has_value();
    query.until     = until_.value_or(0);
    query.limit     = limit_;
    return query;
}

MetadataStreamChange MetadataStreamChange::FromFfi(ffi::MetadataChangeBody &body) {
    MetadataStreamChange change;
    change.stream_id_         = body.stream_id;
    change.stream_created_op_ = body.stream_created_op;
    change.created_at_        = body.created_at;
    change.name_              = std::string(body.name.data(), body.name.size());
    if (body.options_readable) {
        change.options_ = ResourceOptions::FromFfi(std::move(body.options), std::move(body.derived_options));
    }
    return change;
}

MetadataStreamDeleted MetadataStreamDeleted::FromFfi(ffi::MetadataChangeBody &body) {
    MetadataStreamDeleted change;
    change.stream_id_         = body.stream_id;
    change.stream_created_op_ = body.stream_created_op;
    change.created_at_        = body.created_at;
    change.name_              = std::string(body.name.data(), body.name.size());
    if (body.has_requested_op) {
        change.requested_op_ = body.requested_op;
    }
    return change;
}

MetadataTopicChange MetadataTopicChange::FromFfi(ffi::MetadataChangeBody &body) {
    MetadataTopicChange change;
    change.stream_id_         = body.stream_id;
    change.stream_created_op_ = body.stream_created_op;
    change.topic_id_          = body.topic_id;
    change.topic_created_op_  = body.topic_created_op;
    change.created_at_        = body.created_at;
    change.name_              = std::string(body.name.data(), body.name.size());
    change.partitions_count_  = body.partitions_count;
    if (body.options_readable) {
        change.options_ = ResourceOptions::FromFfi(std::move(body.options), std::move(body.derived_options));
    }
    return change;
}

MetadataTopicItem MetadataTopicItem::FromFfi(ffi::MetadataChangeBody &body) {
    MetadataTopicItem item;
    item.stream_id_         = body.stream_id;
    item.stream_created_op_ = body.stream_created_op;
    item.topic_id_          = body.topic_id;
    item.topic_created_op_  = body.topic_created_op;
    item.created_at_        = body.created_at;
    item.name_              = std::string(body.name.data(), body.name.size());
    if (body.options_readable) {
        item.options_ = ResourceOptions::FromFfi(std::move(body.options), std::move(body.derived_options));
    }
    return item;
}

MetadataTopicDeleted MetadataTopicDeleted::FromFfi(ffi::MetadataChangeBody &body) {
    MetadataTopicDeleted change;
    change.stream_id_         = body.stream_id;
    change.stream_created_op_ = body.stream_created_op;
    change.topic_id_          = body.topic_id;
    change.topic_created_op_  = body.topic_created_op;
    change.created_at_        = body.created_at;
    change.name_              = std::string(body.name.data(), body.name.size());
    if (body.has_requested_op) {
        change.requested_op_ = body.requested_op;
    }
    return change;
}

MetadataPartitionsChanged MetadataPartitionsChanged::FromFfi(ffi::MetadataChangeBody &body) {
    MetadataPartitionsChanged change;
    change.stream_id_         = body.stream_id;
    change.stream_created_op_ = body.stream_created_op;
    change.topic_id_          = body.topic_id;
    change.topic_created_op_  = body.topic_created_op;
    change.partitions_count_  = body.partitions_count;
    change.removed_partition_ids_.assign(body.partition_ids.begin(), body.partition_ids.end());
    if (body.has_requested_op) {
        change.requested_op_ = body.requested_op;
    }
    return change;
}

MetadataPartitionsItem MetadataPartitionsItem::FromFfi(ffi::MetadataChangeBody &body) {
    MetadataPartitionsItem item;
    item.stream_id_         = body.stream_id;
    item.stream_created_op_ = body.stream_created_op;
    item.topic_id_          = body.topic_id;
    item.topic_created_op_  = body.topic_created_op;
    item.partitions_count_  = body.partitions_count;
    return item;
}

MetadataConsumerGroupCreated MetadataConsumerGroupCreated::FromFfi(ffi::MetadataChangeBody &body) {
    MetadataConsumerGroupCreated change;
    change.stream_id_             = body.stream_id;
    change.stream_created_op_     = body.stream_created_op;
    change.topic_id_              = body.topic_id;
    change.topic_created_op_      = body.topic_created_op;
    change.group_id_              = body.group_id;
    change.name_                  = std::string(body.name.data(), body.name.size());
    change.consumer_groups_count_ = body.consumer_groups_count;
    return change;
}

MetadataConsumerGroupDeleted MetadataConsumerGroupDeleted::FromFfi(ffi::MetadataChangeBody &body) {
    MetadataConsumerGroupDeleted change;
    change.stream_id_             = body.stream_id;
    change.stream_created_op_     = body.stream_created_op;
    change.topic_id_              = body.topic_id;
    change.topic_created_op_      = body.topic_created_op;
    change.group_id_              = body.group_id;
    change.name_                  = std::string(body.name.data(), body.name.size());
    change.consumer_groups_count_ = body.consumer_groups_count;
    if (body.has_requested_op) {
        change.requested_op_ = body.requested_op;
    }
    return change;
}

MetadataConsumerGroupItem MetadataConsumerGroupItem::FromFfi(ffi::MetadataChangeBody &body) {
    MetadataConsumerGroupItem item;
    item.stream_id_         = body.stream_id;
    item.stream_created_op_ = body.stream_created_op;
    item.topic_id_          = body.topic_id;
    item.topic_created_op_  = body.topic_created_op;
    item.group_id_          = body.group_id;
    item.name_              = std::string(body.name.data(), body.name.size());
    return item;
}

MetadataMemberJoined MetadataMemberJoined::FromFfi(ffi::MetadataChangeBody &body) {
    MetadataMemberJoined change;
    change.stream_id_         = body.stream_id;
    change.stream_created_op_ = body.stream_created_op;
    change.topic_id_          = body.topic_id;
    change.topic_created_op_  = body.topic_created_op;
    change.group_id_          = body.group_id;
    change.member_id_         = body.member_id;
    change.client_id_         = absl::MakeUint128(body.client_id_hi, body.client_id_lo);
    change.members_count_     = body.members_count;
    change.partition_ids_.assign(body.partition_ids.begin(), body.partition_ids.end());
    return change;
}

MetadataMemberLeft MetadataMemberLeft::FromFfi(ffi::MetadataChangeBody &body) {
    MetadataMemberLeft change;
    change.stream_id_         = body.stream_id;
    change.stream_created_op_ = body.stream_created_op;
    change.topic_id_          = body.topic_id;
    change.topic_created_op_  = body.topic_created_op;
    change.group_id_          = body.group_id;
    change.member_id_         = body.member_id;
    change.client_id_         = absl::MakeUint128(body.client_id_hi, body.client_id_lo);
    change.members_count_     = body.members_count;
    change.reason_            = static_cast<MetadataMemberLeftReason>(body.reason);
    return change;
}

MetadataPartitionHandedOver MetadataPartitionHandedOver::FromFfi(ffi::MetadataChangeBody &body) {
    MetadataPartitionHandedOver change;
    change.stream_id_         = body.stream_id;
    change.stream_created_op_ = body.stream_created_op;
    change.topic_id_          = body.topic_id;
    change.topic_created_op_  = body.topic_created_op;
    change.group_id_          = body.group_id;
    change.partition_id_      = body.partition_id;
    if (body.has_member_id) {
        change.member_id_ = body.member_id;
    }
    return change;
}

MetadataMemberItem MetadataMemberItem::FromFfi(ffi::MetadataChangeBody &body) {
    MetadataMemberItem item;
    item.stream_id_         = body.stream_id;
    item.stream_created_op_ = body.stream_created_op;
    item.topic_id_          = body.topic_id;
    item.topic_created_op_  = body.topic_created_op;
    item.group_id_          = body.group_id;
    item.member_id_         = body.member_id;
    item.client_id_         = absl::MakeUint128(body.client_id_hi, body.client_id_lo);
    item.partition_ids_.assign(body.partition_ids.begin(), body.partition_ids.end());
    return item;
}

MetadataUserChange MetadataUserChange::FromFfi(ffi::MetadataChangeBody &body) {
    MetadataUserChange change;
    change.user_id_         = body.user_id;
    change.user_created_at_ = body.user_created_at;
    change.username_        = std::string(body.name.data(), body.name.size());
    change.status_          = static_cast<UserStatus>(body.status);
    if (body.has_permissions) {
        change.permissions_ = ::iggy::Permissions::FromFfi(body.permissions);
    }
    if (body.options_readable) {
        change.options_ = ResourceOptions::FromFfi(std::move(body.options), std::move(body.derived_options));
    }
    return change;
}

MetadataUserIdentity MetadataUserIdentity::FromFfi(ffi::MetadataChangeBody &body) {
    MetadataUserIdentity change;
    change.user_id_         = body.user_id;
    change.user_created_at_ = body.user_created_at;
    change.username_        = std::string(body.name.data(), body.name.size());
    return change;
}

MetadataUserPermissionsUpdated MetadataUserPermissionsUpdated::FromFfi(ffi::MetadataChangeBody &body) {
    MetadataUserPermissionsUpdated change;
    change.user_id_         = body.user_id;
    change.user_created_at_ = body.user_created_at;
    change.username_        = std::string(body.name.data(), body.name.size());
    if (body.has_permissions) {
        change.permissions_ = ::iggy::Permissions::FromFfi(body.permissions);
    }
    change.reason_ = static_cast<MetadataPermissionsUpdatedReason>(body.reason);
    return change;
}

MetadataTokenChange MetadataTokenChange::FromFfi(ffi::MetadataChangeBody &body) {
    MetadataTokenChange change;
    change.user_id_         = body.user_id;
    change.user_created_at_ = body.user_created_at;
    change.name_            = std::string(body.name.data(), body.name.size());
    if (body.has_expiry) {
        change.expiry_ = body.expiry;
    }
    return change;
}

MetadataTokenDeleted MetadataTokenDeleted::FromFfi(ffi::MetadataChangeBody &body) {
    MetadataTokenDeleted change;
    change.user_id_         = body.user_id;
    change.user_created_at_ = body.user_created_at;
    change.name_            = std::string(body.name.data(), body.name.size());
    change.reason_          = static_cast<MetadataTokenDeletedReason>(body.reason);
    return change;
}

MetadataSession MetadataSession::FromFfi(ffi::MetadataChangeBody &body) {
    MetadataSession change;
    change.user_id_         = body.user_id;
    change.user_created_at_ = body.user_created_at;
    change.client_id_       = absl::MakeUint128(body.client_id_hi, body.client_id_lo);
    change.session_         = body.session;
    return change;
}

MetadataSessionClosed MetadataSessionClosed::FromFfi(ffi::MetadataChangeBody &body) {
    MetadataSessionClosed change;
    change.user_id_         = body.user_id;
    change.user_created_at_ = body.user_created_at;
    change.client_id_       = absl::MakeUint128(body.client_id_hi, body.client_id_lo);
    change.session_         = body.session;
    change.reason_          = static_cast<MetadataSessionClosedReason>(body.reason);
    return change;
}

MetadataChangeRecord MetadataChangeRecord::FromFfi(ffi::MetadataChangeRecord record) {
    const auto checksum = absl::MakeUint128(record.checksum_hi, record.checksum_lo);
    std::optional<std::uint32_t> actor_user_id;
    if (record.has_actor_user_id) {
        actor_user_id = record.actor_user_id;
    }
    switch (record.form) {
        case ffi::MetadataChangeForm::Known: {
            const auto kind = static_cast<MetadataChangeKind>(record.kind);
            return MetadataChangeRecord(record.op, record.ordinal, checksum, record.timestamp, actor_user_id, kind,
                                        static_cast<MetadataChangeGroup>(record.group), BodyFromFfi(kind, record.body));
        }
        case ffi::MetadataChangeForm::Unknown: {
            MetadataUnknownChange change;
            change.group_code_ = record.group;
            change.kind_code_  = record.kind;
            change.body_.assign(record.body.unknown_body.begin(), record.body.unknown_body.end());
            return MetadataChangeRecord(record.op, record.ordinal, checksum, record.timestamp, actor_user_id,
                                        std::nullopt, std::nullopt, std::move(change));
        }
        case ffi::MetadataChangeForm::UnknownJson: {
            MetadataUnknownJsonChange change;
            change.group_ = std::string(record.group_name.data(), record.group_name.size());
            change.kind_  = std::string(record.kind_name.data(), record.kind_name.size());
            change.json_.assign(record.body.unknown_body.begin(), record.body.unknown_body.end());
            return MetadataChangeRecord(record.op, record.ordinal, checksum, record.timestamp, actor_user_id,
                                        std::nullopt, std::nullopt, std::move(change));
        }
    }
    throw IggyException("Unknown metadata change record form");
}

MetadataChangeRecord::Body MetadataChangeRecord::BodyFromFfi(MetadataChangeKind kind, ffi::MetadataChangeBody &body) {
    switch (kind) {
        case MetadataChangeKind::StreamCreated:
        case MetadataChangeKind::StreamUpdated:
            return MetadataStreamChange::FromFfi(body);
        case MetadataChangeKind::StreamDeleted:
            return MetadataStreamDeleted::FromFfi(body);
        case MetadataChangeKind::TopicCreated:
        case MetadataChangeKind::TopicUpdated:
            return MetadataTopicChange::FromFfi(body);
        case MetadataChangeKind::TopicDeleted:
            return MetadataTopicDeleted::FromFfi(body);
        case MetadataChangeKind::PartitionsChanged:
            return MetadataPartitionsChanged::FromFfi(body);
        case MetadataChangeKind::ConsumerGroupCreated:
            return MetadataConsumerGroupCreated::FromFfi(body);
        case MetadataChangeKind::ConsumerGroupDeleted:
            return MetadataConsumerGroupDeleted::FromFfi(body);
        case MetadataChangeKind::ConsumerGroupMemberJoined:
            return MetadataMemberJoined::FromFfi(body);
        case MetadataChangeKind::ConsumerGroupMemberLeft:
            return MetadataMemberLeft::FromFfi(body);
        case MetadataChangeKind::ConsumerGroupPartitionHandedOver:
            return MetadataPartitionHandedOver::FromFfi(body);
        case MetadataChangeKind::UserCreated:
        case MetadataChangeKind::UserUpdated:
            return MetadataUserChange::FromFfi(body);
        case MetadataChangeKind::UserDeleted:
        case MetadataChangeKind::UserPasswordChanged:
            return MetadataUserIdentity::FromFfi(body);
        case MetadataChangeKind::UserPermissionsUpdated:
            return MetadataUserPermissionsUpdated::FromFfi(body);
        case MetadataChangeKind::PersonalAccessTokenCreated:
            return MetadataTokenChange::FromFfi(body);
        case MetadataChangeKind::PersonalAccessTokenDeleted:
            return MetadataTokenDeleted::FromFfi(body);
        case MetadataChangeKind::SessionRegistered:
            return MetadataSession::FromFfi(body);
        case MetadataChangeKind::SessionClosed:
            return MetadataSessionClosed::FromFfi(body);
    }
    throw IggyException("Unknown metadata change kind");
}

MetadataCurrentItem MetadataCurrentItem::FromFfi(ffi::MetadataCurrentItem item) {
    switch (item.form) {
        case ffi::MetadataChangeForm::Known: {
            const auto group = static_cast<MetadataChangeGroup>(item.group);
            return MetadataCurrentItem(group, BodyFromFfi(group, item.body));
        }
        case ffi::MetadataChangeForm::Unknown: {
            MetadataUnknownItem value;
            value.group_code_ = item.group;
            value.body_.assign(item.body.unknown_body.begin(), item.body.unknown_body.end());
            return MetadataCurrentItem(std::nullopt, std::move(value));
        }
        case ffi::MetadataChangeForm::UnknownJson: {
            MetadataUnknownJsonItem value;
            value.group_ = std::string(item.group_name.data(), item.group_name.size());
            value.json_.assign(item.body.unknown_body.begin(), item.body.unknown_body.end());
            return MetadataCurrentItem(std::nullopt, std::move(value));
        }
    }
    throw IggyException("Unknown metadata current item form");
}

MetadataCurrentItem::Body MetadataCurrentItem::BodyFromFfi(MetadataChangeGroup group, ffi::MetadataChangeBody &body) {
    switch (group) {
        case MetadataChangeGroup::Streams:
            return MetadataStreamChange::FromFfi(body);
        case MetadataChangeGroup::Topics:
            return MetadataTopicItem::FromFfi(body);
        case MetadataChangeGroup::Partitions:
            return MetadataPartitionsItem::FromFfi(body);
        case MetadataChangeGroup::ConsumerGroups:
            return MetadataConsumerGroupItem::FromFfi(body);
        case MetadataChangeGroup::ConsumerGroupMembers:
            return MetadataMemberItem::FromFfi(body);
        case MetadataChangeGroup::Users:
            return MetadataUserChange::FromFfi(body);
        case MetadataChangeGroup::PersonalAccessTokens:
            return MetadataTokenChange::FromFfi(body);
        case MetadataChangeGroup::Sessions:
            return MetadataSession::FromFfi(body);
    }
    throw IggyException("Unknown metadata change group");
}

MetadataChanges MetadataChanges::FromFfi(ffi::MetadataChanges changes) {
    MetadataChanges result;
    result.status_ = static_cast<MetadataChangeStatus>(changes.status);
    result.phase_  = static_cast<MetadataChangePhase>(changes.phase);
    if (changes.has_log_id) {
        result.log_id_ = absl::MakeUint128(changes.log_id_hi, changes.log_id_lo);
    }
    result.oldest_op_      = changes.oldest_op;
    result.retained_since_ = changes.retained_since;
    result.head_op_        = changes.head_op;
    if (changes.has_next) {
        result.next_ = MetadataChangeCursor::FromFfi(std::move(changes.next));
    }
    result.has_more_ = changes.has_more;
    result.records_.reserve(changes.records.size());
    for (auto &record : changes.records) {
        result.records_.push_back(MetadataChangeRecord::FromFfi(std::move(record)));
    }
    result.items_.reserve(changes.items.size());
    for (auto &item : changes.items) {
        result.items_.push_back(MetadataCurrentItem::FromFfi(std::move(item)));
    }
    if (changes.has_current_page_token) {
        result.current_page_token_ = MetadataCurrentPageToken::FromFfi(std::move(changes.current_page_token));
    }
    return result;
}

ffi::PageQuery PageQuery::ToFfi() const {
    ffi::PageQuery query{};
    query.order      = static_cast<ffi::PageOrder>(order_);
    query.descending = descending_;
    query.limit      = limit_;
    query.has_cursor = cursor_.has_value();
    if (cursor_) {
        query.cursor = TextToFfiBytes(*cursor_);
    }
    return query;
}

ffi::NamedPageQuery NamedPageQuery::ToFfi() const {
    ffi::NamedPageQuery query{};
    query.page     = page_.ToFfi();
    query.has_name = name_.has_value();
    if (name_) {
        query.name = TextToFfiBytes(*name_);
    }
    return query;
}

StreamsPage StreamsPage::FromFfi(ffi::StreamsPage page) {
    StreamsPage result;
    result.items_.reserve(page.items.size());
    for (auto &stream : page.items) {
        result.items_.push_back(Stream::FromFfi(std::move(stream)));
    }
    result.next_ = TextFromFfi(page.has_next, page.next);
    return result;
}

TopicsPage TopicsPage::FromFfi(ffi::TopicsPage page) {
    TopicsPage result;
    result.items_.reserve(page.items.size());
    for (auto &topic : page.items) {
        result.items_.push_back(Topic::FromFfi(std::move(topic)));
    }
    result.next_ = TextFromFfi(page.has_next, page.next);
    return result;
}

PartitionsPage PartitionsPage::FromFfi(ffi::PartitionsPage page) {
    PartitionsPage result;
    result.items_.reserve(page.items.size());
    for (auto &partition : page.items) {
        result.items_.push_back(Partition::FromFfi(std::move(partition)));
    }
    result.next_ = TextFromFfi(page.has_next, page.next);
    return result;
}

ConsumerGroupsPage ConsumerGroupsPage::FromFfi(ffi::ConsumerGroupsPage page) {
    ConsumerGroupsPage result;
    result.items_.reserve(page.items.size());
    for (auto &group : page.items) {
        result.items_.push_back(ConsumerGroup::FromFfi(std::move(group)));
    }
    result.next_ = TextFromFfi(page.has_next, page.next);
    return result;
}

UsersPage UsersPage::FromFfi(ffi::UsersPage page) {
    UsersPage result;
    result.items_.reserve(page.items.size());
    for (auto &user : page.items) {
        result.items_.push_back(UserInfo::FromFfi(std::move(user)));
    }
    result.next_ = TextFromFfi(page.has_next, page.next);
    return result;
}

}  // namespace iggy
