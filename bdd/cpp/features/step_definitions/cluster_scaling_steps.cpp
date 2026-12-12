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

#define CUKE_OBJECT_PREFIX IggyBddClusterScaling

#include <gtest/gtest.h>
#include <cucumber-cpp/autodetect.hpp>

#include <chrono>
#include <thread>

#include "world.hpp"

namespace {
struct ClusterContext {
    std::optional<iggy::IggyBlockingClient> client;
    std::vector<iggy::ClusterMember> voters;
    iggy::MaintainClusterNode request;
    iggy::ClusterMutation receipt;
};
}  // namespace

GIVEN("^I am authenticated on the cluster leader$") {
    cucumber::ScenarioScope<ClusterContext> context;
    context->client.emplace(
        iggy::IggyBlockingClient::Builder()
            .WithServerAddress(bdd::required_env("IGGY_TCP_ADDRESS_LEADER"))
            .WithAutoLogin(bdd::required_env("IGGY_ROOT_USERNAME"), bdd::required_env("IGGY_ROOT_PASSWORD"))
            .Build());
    context->client->Connect();
}

WHEN("^I read cluster members one at a time$") {
    cucumber::ScenarioScope<ClusterContext> context;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
    do {
        iggy::PageQuery query;
        query.SetLimit(1);
        auto first = context->client->GetClusterMembersPage(query);
        ASSERT_EQ(first.members.items.size(), 1U);
        ASSERT_TRUE(first.members.next.has_value());
        auto last = context->client->GetClusterMembersPage(query.SetCursor(*first.members.next));
        ASSERT_EQ(last.members.items.size(), 1U);
        ASSERT_FALSE(last.members.next.has_value());
        ASSERT_EQ(first.cluster_id, last.cluster_id);
        const auto unbound = std::string(32, '0');
        if (first.revision == last.revision && first.members.items.front().storage_incarnation != unbound &&
            last.members.items.front().storage_incarnation != unbound) {
            context->request.expected_revision = first.revision;
            context->voters                    = {first.members.items.front(), last.members.items.front()};
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    } while (std::chrono::steady_clock::now() < deadline);
    FAIL() << "Static disk bindings did not converge";
}

THEN("^I should see voters 0 and 1 in order with bound storage$") {
    cucumber::ScenarioScope<ClusterContext> context;
    ASSERT_EQ(context->voters.size(), 2U);
    for (std::size_t slot = 0; slot < context->voters.size(); ++slot) {
        const auto &member = context->voters[slot];
        EXPECT_EQ(member.node_id, slot);
        EXPECT_EQ(member.committed_role, iggy::ClusterCommittedRole::Voter);
        EXPECT_NE(member.storage_incarnation, std::string(32, '0'));
    }
}

WHEN("^I request maintenance for node 1 at the observed revision$") {
    cucumber::ScenarioScope<ClusterContext> context;
    context->request.node_id    = 1;
    context->request.request_id = iggy::GenerateClusterRequestId();
    context->receipt            = context->client->MaintainClusterNode(context->request);
    ASSERT_FALSE(context->receipt.existing);
}

THEN("^replaying the request should return the same operation$") {
    cucumber::ScenarioScope<ClusterContext> context;
    const auto replay = context->client->MaintainClusterNode(context->request);
    EXPECT_TRUE(replay.existing);
    EXPECT_EQ(replay.operation_id, context->receipt.operation_id);
    EXPECT_EQ(replay.revision, context->receipt.revision);
}

THEN("^the active operation should show maintenance on node 1$") {
    cucumber::ScenarioScope<ClusterContext> context;
    const auto operation = context->client->GetClusterOperation(iggy::ClusterOperationSelector::Active());
    EXPECT_EQ(operation.kind, iggy::ClusterOperationKind::Maintenance);
    EXPECT_EQ(operation.state, iggy::ClusterOperationState::InProgress);
    EXPECT_EQ(operation.node_id, 1U);
    EXPECT_EQ(operation.operation_id, context->receipt.operation_id);
}

WHEN("^I cancel the maintenance operation$") {
    cucumber::ScenarioScope<ClusterContext> context;
    const auto receipt = context->client->CancelClusterOperation(
        {iggy::GenerateClusterRequestId(), context->receipt.revision, context->receipt.operation_id});
    EXPECT_EQ(receipt.operation_id, context->receipt.operation_id);
}

THEN("^the operation should be cancelled$") {
    cucumber::ScenarioScope<ClusterContext> context;
    const auto operation =
        context->client->GetClusterOperation(iggy::ClusterOperationSelector::Operation(context->receipt.operation_id));
    EXPECT_EQ(operation.state, iggy::ClusterOperationState::Cancelled);
}
