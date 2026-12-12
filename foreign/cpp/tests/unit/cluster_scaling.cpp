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

#include <cstdint>
#include <fstream>
#include <limits>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#include "iggy.hpp"

TEST(ClusterScaling, DerivesClusterBoundJoinGrantVerifiers) {
    std::ifstream input("tests/fixtures/cluster_scaling.json");
    ASSERT_TRUE(input);
    const auto grant  = nlohmann::json::parse(input).at("join_grant");
    const auto secret = grant.at("secret_hex").get<std::string>();
    ASSERT_EQ(grant.at("cases").size(), 2U);
    for (const auto &test : grant.at("cases")) {
        const auto id = test.at("cluster_id_hex").get<std::string>();
        EXPECT_EQ(iggy::DeriveJoinGrantVerifier(id, secret), test.at("verifier_hex").get<std::string>());
    }
}

TEST(ClusterScaling, RejectsInvalidGrantMaterialWithoutExposingTheSecret) {
    const auto secret = iggy::GenerateJoinGrantSecret();
    const auto id     = iggy::GenerateClusterRequestId();
    std::ostringstream printed;
    printed << secret;
    EXPECT_EQ(printed.str(), "JoinGrantSecret(<redacted>)");
    const auto hex = secret.ExposeHex();
    ASSERT_EQ(hex.size(), 64U);
    EXPECT_EQ(iggy::DeriveJoinGrantVerifier(id, secret), iggy::DeriveJoinGrantVerifier(id, hex));
    ASSERT_EQ(id.size(), 32U);
    EXPECT_NE(id, std::string(32, '0'));
    EXPECT_EQ(iggy::DeriveJoinGrantVerifier(id, secret).size(), 64U);
    EXPECT_THROW(iggy::DeriveJoinGrantVerifier("+" + id.substr(1), secret), iggy::IggyException);
    try {
        iggy::DeriveJoinGrantVerifier(id, hex.substr(0, 63) + "z");
        FAIL() << "Accepted a malformed join secret";
    } catch (const iggy::IggyException &error) {
        EXPECT_EQ(std::string(error.what()).find(hex.substr(0, 16)), std::string::npos);
    }
}

TEST(ClusterScaling, PreservesOrderedVotersAndFullWidthIds) {
    const auto request      = iggy::GenerateClusterRequestId();
    constexpr auto revision = std::numeric_limits<std::uint64_t>::max();
    const std::vector<std::uint8_t> voters{31, 1, 2};
    const auto movement = iggy::MoveClusterPartition{request, revision, 3, 4, 5, voters, 31}.ToFfi();
    EXPECT_EQ(movement.expected_revision, revision);
    EXPECT_EQ(std::string(movement.request_id), request);
    EXPECT_EQ(std::vector<std::uint8_t>(movement.target_nodes.begin(), movement.target_nodes.end()), voters);
    const auto promotion = iggy::PromoteMetadataVoters{request, revision, voters, 31}.ToFfi();
    EXPECT_EQ(std::vector<std::uint8_t>(promotion.nodes.begin(), promotion.nodes.end()), voters);
    const auto cancellation = iggy::CancelClusterOperation{request, revision, 1ULL << 63}.ToFfi();
    EXPECT_EQ(cancellation.operation_id, 1ULL << 63);
}

TEST(ClusterScaling, SelectsOperationsByActiveIdOrRequest) {
    const auto active = iggy::ClusterOperationSelector::Active().ToFfi();
    EXPECT_EQ(std::string(active.kind), "active");
    const auto operation = iggy::ClusterOperationSelector::Operation(1ULL << 63).ToFfi();
    EXPECT_EQ(std::string(operation.kind), "operation");
    EXPECT_EQ(operation.operation_id, 1ULL << 63);
    const auto id      = iggy::GenerateClusterRequestId();
    const auto request = iggy::ClusterOperationSelector::Request(id).ToFfi();
    EXPECT_EQ(std::string(request.kind), "request");
    EXPECT_EQ(std::string(request.request_id), id);
}

TEST(ClusterScaling, PreservesPlacementProgressAndZeroOffsets) {
    iggy::ffi::ClusterOperation reply{};
    reply.observation.observer_role = "primary";
    reply.blocker                   = "no_eligible_destination";
    reply.kind                      = "evacuation";
    reply.state                     = "in_progress";
    reply.operation_id              = 1ULL << 63;
    iggy::ffi::ClusterPlacementStatus placement{};
    placement.phase = "moving";
    placement.subject_nodes.push_back(2);
    placement.awaiting_voters.push_back(31);
    placement.blocked_node.push_back(0);
    placement.blocked_group.push_back(42);
    placement.choices.push_back("cancel");
    iggy::ffi::ClusterNodeStop stop{};
    stop.kind      = "assessed";
    stop.node_id   = 2;
    stop.primaries = 1;
    placement.stop.push_back(std::move(stop));
    reply.placement.push_back(std::move(placement));

    iggy::ffi::ClusterGroupProgress group{};
    group.namespace_id     = 42;
    group.created_revision = 7;
    iggy::ffi::ClusterGroupMovement movement{};
    movement.phase        = "staging";
    movement.target_epoch = 9;
    movement.target_nodes.push_back(0);
    movement.target_nodes.push_back(31);
    movement.primary_node.push_back(0);
    movement.witnesses_present.push_back(31);
    movement.missing_nodes.push_back(0);
    movement.released_nodes.push_back(2);
    iggy::ffi::ClusterStoreBlocker blocker{};
    blocker.reason = "unreadable_segment";
    blocker.start_offset.push_back(0);
    movement.store_blocker.push_back(std::move(blocker));
    group.movement.push_back(std::move(movement));
    reply.groups.items.push_back(std::move(group));
    reply.groups.next.push_back("pg1_ASoAAAAAAAAA");

    const auto operation = iggy::ClusterOperation::FromFfi(std::move(reply));
    EXPECT_EQ(operation.kind, iggy::ClusterOperationKind::Evacuation);
    EXPECT_EQ(operation.state, iggy::ClusterOperationState::InProgress);
    EXPECT_EQ(operation.operation_id, 1ULL << 63);
    ASSERT_TRUE(operation.placement);
    EXPECT_EQ(operation.placement->blocked_node, 0);
    EXPECT_EQ(operation.placement->blocked_group, 42);
    EXPECT_EQ(operation.observation.observer_role, iggy::ClusterObserverRole::Primary);
    EXPECT_EQ(operation.blocker, iggy::ClusterOperationBlocker::NoEligibleDestination);
    EXPECT_EQ(operation.placement->phase, iggy::ClusterPlacementPhase::Moving);
    EXPECT_EQ(operation.placement->choices,
              std::vector<iggy::ClusterOperationChoice>{iggy::ClusterOperationChoice::Cancel});
    ASSERT_TRUE(operation.placement->stop);
    EXPECT_EQ(operation.placement->stop->kind, iggy::ClusterNodeStopKind::Assessed);
    EXPECT_EQ(operation.placement->stop->primaries, 1U);
    EXPECT_EQ(operation.groups.next, "pg1_ASoAAAAAAAAA");
    ASSERT_EQ(operation.groups.items.size(), 1U);
    const auto &item = operation.groups.items.front();
    EXPECT_FALSE(item.activation);
    ASSERT_TRUE(item.movement);
    EXPECT_EQ(item.movement->target_nodes, (std::vector<std::uint8_t>{0, 31}));
    EXPECT_EQ(item.movement->primary_node, 0);
    EXPECT_EQ(item.movement->missing_nodes, std::vector<std::uint8_t>{0});
    ASSERT_TRUE(item.movement->store_blocker);
    EXPECT_EQ(item.movement->phase, iggy::ClusterGroupMovePhase::Staging);
    EXPECT_EQ(item.movement->store_blocker->reason, iggy::ClusterStoreBlockerReason::UnreadableSegment);
    EXPECT_EQ(item.movement->store_blocker->start_offset, 0U);
}

TEST(ClusterScaling, KeepsMetadataVotersAndActivationBarriersDistinct) {
    iggy::ffi::ClusterOperation membership{};
    membership.observation.observer_role = "backup";
    membership.blocker                   = "none";
    membership.kind                      = "metadata_membership";
    membership.state                     = "completed";
    iggy::ffi::ClusterMetadataTransition metadata{};
    metadata.phase = "completed";
    metadata.source_voters.push_back(0);
    metadata.target_voters.push_back(0);
    metadata.target_voters.push_back(31);
    metadata.staged_nodes.push_back(31);
    metadata.primary_node = 31;
    membership.metadata.push_back(std::move(metadata));
    const auto voters = iggy::ClusterOperation::FromFfi(std::move(membership));
    ASSERT_TRUE(voters.metadata);
    EXPECT_EQ(voters.metadata->target_voters, (std::vector<std::uint8_t>{0, 31}));
    EXPECT_EQ(voters.metadata->phase, iggy::ClusterGroupMovePhase::Completed);
    EXPECT_EQ(voters.metadata->primary_node, 31);
    EXPECT_FALSE(voters.activation);

    iggy::ffi::ClusterOperation reply{};
    reply.observation.observer_role = "primary";
    reply.blocker                   = "none";
    reply.kind                      = "release_activation";
    reply.state                     = "in_progress";
    iggy::ffi::ClusterActivationStatus activation{};
    activation.groups_total   = 2;
    activation.groups_crossed = 1;
    iggy::ffi::ClusterActivationBlocker blocker{};
    blocker.reason       = "durable_crossing";
    blocker.node_id      = 31;
    blocker.namespace_id = 42;
    activation.blocker.push_back(std::move(blocker));
    reply.activation.push_back(std::move(activation));
    iggy::ffi::ClusterGroupProgress group{};
    group.activation.push_back({101, true});
    reply.groups.items.push_back(std::move(group));
    const auto operation = iggy::ClusterOperation::FromFfi(std::move(reply));
    EXPECT_FALSE(operation.metadata);
    ASSERT_TRUE(operation.activation);
    EXPECT_EQ(operation.activation->groups_crossed, 1U);
    ASSERT_TRUE(operation.activation->blocker);
    EXPECT_EQ(operation.activation->blocker->namespace_id, 42U);
    EXPECT_EQ(operation.activation->blocker->reason, iggy::ClusterActivationBlockerReason::DurableCrossing);
    ASSERT_EQ(operation.groups.items.size(), 1U);
    const auto &item = operation.groups.items.front();
    EXPECT_FALSE(item.movement);
    ASSERT_TRUE(item.activation);
    EXPECT_EQ(item.activation->barrier_op, 101U);
    EXPECT_TRUE(item.activation->crossed);
}

TEST(ClusterScaling, RejectsUnknownOperationTagsAndPreservesReplayedReceipts) {
    iggy::ffi::ClusterOperation reply{};
    reply.kind = "unknown";
    EXPECT_THROW(iggy::ClusterOperation::FromFfi(std::move(reply)), iggy::IggyException);
    iggy::ffi::ClusterOperation unknown_blocker{};
    unknown_blocker.kind                      = "maintenance";
    unknown_blocker.state                     = "in_progress";
    unknown_blocker.observation.observer_role = "primary";
    unknown_blocker.blocker                   = "unknown";
    EXPECT_THROW(iggy::ClusterOperation::FromFfi(std::move(unknown_blocker)), iggy::IggyException);
    const auto receipt =
        iggy::ClusterMutation::FromFfi({std::numeric_limits<std::uint64_t>::max(), 1ULL << 63, 31, true});
    EXPECT_EQ(receipt.operation_id, std::numeric_limits<std::uint64_t>::max());
    EXPECT_EQ(receipt.revision, 1ULL << 63);
    EXPECT_EQ(receipt.node_id, 31);
    EXPECT_TRUE(receipt.existing);
}

TEST(ClusterScaling, PreservesOptionalMemberFieldsAndTheNextPage) {
    iggy::ffi::ClusterMembers reply{};
    reply.observation.observer_role = "learner";
    reply.active_operation.push_back(1ULL << 63);
    reply.members.next.push_back("pg1_AR8AAAAAAAAA");
    iggy::ffi::ClusterMember member{};
    member.node_id        = 31;
    member.intent         = "learner";
    member.committed_role = "none";
    member.rack.push_back("rack-z");
    member.observation.reachability = "unknown";
    member.observation.answer_age.push_back(0);
    reply.members.items.push_back(std::move(member));

    const auto page = iggy::ClusterMembers::FromFfi(std::move(reply));
    EXPECT_EQ(page.active_operation, 1ULL << 63);
    EXPECT_EQ(page.members.next, "pg1_AR8AAAAAAAAA");
    ASSERT_EQ(page.members.items.size(), 1U);
    const auto &learner = page.members.items.front();
    EXPECT_EQ(learner.intent, iggy::ClusterMemberIntent::Learner);
    EXPECT_EQ(learner.committed_role, iggy::ClusterCommittedRole::None);
    EXPECT_EQ(learner.rack, "rack-z");
    EXPECT_EQ(learner.observation.reachability, iggy::ClusterReachability::Unknown);
    EXPECT_EQ(learner.observation.answer_age, 0U);
}
