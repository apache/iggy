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
#include <string>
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
    ASSERT_EQ(secret.size(), 64U);
    ASSERT_EQ(id.size(), 32U);
    EXPECT_NE(id, std::string(32, '0'));
    EXPECT_EQ(iggy::DeriveJoinGrantVerifier(id, secret).size(), 64U);
    EXPECT_THROW(iggy::DeriveJoinGrantVerifier("+" + id.substr(1), secret), iggy::IggyException);
    try {
        iggy::DeriveJoinGrantVerifier(id, secret.substr(0, 63) + "z");
        FAIL() << "Accepted a malformed join secret";
    } catch (const iggy::IggyException &error) {
        EXPECT_EQ(std::string(error.what()).find(secret.substr(0, 16)), std::string::npos);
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
    const auto cancellation = iggy::CancelClusterAdmission{request, revision, 1ULL << 63}.ToFfi();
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
