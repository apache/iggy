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

// Unique step-class prefix so the generated CukeObject<n> symbols do not clash with the other
// step files when linked together (see background_steps.cpp for details).
#define CUKE_OBJECT_PREFIX IggyBddResourceOptions

#include <gtest/gtest.h>

#include <cucumber-cpp/autodetect.hpp>

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "world.hpp"

namespace {

constexpr std::size_t kKeyLength = 32;

iggy::Identifier StreamIdentifier(const bdd::GlobalContext &context) {
    return iggy::Identifier::Numeric(context.last_stream_id.value());
}

void CreateStream(bdd::GlobalContext &context,
                  const std::string &name,
                  const std::optional<std::vector<std::uint8_t>> &key) {
    iggy::StreamCreateOptions options;
    if (key) {
        options.SetEncryptionKey(*key);
    }
    const auto stream       = bdd::sdk_client(context).CreateStream(name, options);
    context.last_stream_id  = stream.Id();
    context.last_stream_key = key;
}

void CreateTopic(bdd::GlobalContext &context, const std::string &name, iggy::TopicCreateOptions options) {
    const auto topic      = bdd::sdk_client(context).CreateTopic(StreamIdentifier(context), name, options);
    context.last_topic_id = topic.Id();
}

}  // namespace

WHEN("^I create a stream named \"([^\"]+)\" with an encryption key of 32 bytes valued ([0-9]+)$") {
    REGEX_PARAM(std::string, name);
    REGEX_PARAM(int, byte);
    cucumber::ScenarioScope<bdd::GlobalContext> context;

    CreateStream(*context, name, std::vector<std::uint8_t>(kKeyLength, static_cast<std::uint8_t>(byte)));
}

WHEN("^I create a stream named \"([^\"]+)\" without an encryption key$") {
    REGEX_PARAM(std::string, name);
    cucumber::ScenarioScope<bdd::GlobalContext> context;

    CreateStream(*context, name, std::nullopt);
}

WHEN("^I create a topic named \"([^\"]+)\" with ([0-9]+) partitions? in the stream$") {
    REGEX_PARAM(std::string, name);
    REGEX_PARAM(int, partitions_count);
    cucumber::ScenarioScope<bdd::GlobalContext> context;

    CreateTopic(*context, name,
                iggy::TopicCreateOptions()
                    .SetPartitionsCount(static_cast<std::uint32_t>(partitions_count))
                    .SetMessageExpiry(iggy::Expiry::NeverExpire()));
}

WHEN("^I rename the stream to \"([^\"]+)\"$") {
    REGEX_PARAM(std::string, name);
    cucumber::ScenarioScope<bdd::GlobalContext> context;

    bdd::sdk_client(*context).UpdateStream(StreamIdentifier(*context), iggy::StreamUpdateOptions().SetName(name));
}
