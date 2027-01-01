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

// The methods: decode the arguments, call the SDK through its generated bridge, and return the
// canonical form of the result. Each test client uses one iggy::ffi::Client so every bridge call
// shares its connection and reports structured errors through ErrorInfo. IggyBlockingClient also
// supports sends, pings and raw requests, but its bridge handle is private.

#include <iomanip>
#include <limits>
#include <map>
#include <sstream>
#include <string>
#include <utility>

#include "args.hpp"
#include "canonical.hpp"

namespace agent {

namespace {

// The budget of a resolution that names none: IggyBlockingClient::kDefaultResolutionTimeout.
constexpr std::uint64_t kDefaultResolveMicros = 30'000'000;
// MetadataChangesQuery::kDefaultLimit of the SDK.
constexpr std::uint32_t kDefaultMetadataLimit = 100;
// PageQuery::kDefaultLimit of the SDK.
constexpr std::uint32_t kDefaultPageLimit = 100;
// The values of absent arguments, as conformance/README.md lists them.
constexpr std::uint64_t kDefaultMaxWaitMicros = 0;
constexpr std::uint32_t kDefaultMinCount      = 1;
constexpr std::uint32_t kDefaultConsumerCount = 1000;

using Method = Json (*)(const ClientCall &call, Args &args);

ffi::PollOptions PollOptionsOf(Args &args) {
    auto options = ffi::default_poll_options();
    SetCommit(options, args.Optional("commit"));
    const auto *max_wait    = args.Optional("max_wait_ms");
    options.max_wait_micros = max_wait != nullptr ? MillisAsMicros(*max_wait, "max_wait_ms") : kDefaultMaxWaitMicros;
    return options;
}

Json Connect(const ClientCall &call, Args &args) {
    args.Finish();
    Sdk([&](ffi::ErrorInfo &info) { call.client.connect(info); });
    return nullptr;
}

Json Disconnect(const ClientCall &call, Args &args) {
    args.Finish();
    Sdk([&](ffi::ErrorInfo &info) { call.client.disconnect(info); });
    return nullptr;
}

Json Ping(const ClientCall &call, Args &args) {
    args.Finish();
    Sdk([&](ffi::ErrorInfo &info) { call.client.ping(info); });
    return nullptr;
}

Json LoginUser(const ClientCall &call, Args &args) {
    const auto username = Text(args.Required("username"), "username");
    const auto password = Text(args.Required("password"), "password");
    args.Finish();
    const auto login = Sdk([&](ffi::ErrorInfo &info) { return call.client.login_user(username, password, info); });
    return {{"user_id", login.user_id}};
}

Json LogoutUser(const ClientCall &call, Args &args) {
    args.Finish();
    Sdk([&](ffi::ErrorInfo &info) { call.client.logout_user(info); });
    return nullptr;
}

Json GetStream(const ClientCall &call, Args &args) {
    auto stream = Identifier(args.Required("stream_id"));
    args.Finish();
    const auto found = Sdk([&](ffi::ErrorInfo &info) { return call.client.get_stream(std::move(stream), info); });
    return found.empty() ? Json(nullptr) : StreamDetailsJson(found[0]);
}

Json GetStreams(const ClientCall &call, Args &args) {
    args.Finish();
    const auto streams = Sdk([&](ffi::ErrorInfo &info) { return call.client.get_streams(info); });
    auto view          = Json::array();
    for (const auto &stream : streams) {
        view.push_back(StreamJson(stream));
    }
    return view;
}

// The query of one page of a list. The cursor is the `next` text of the page before, which the SDK parses.
ffi::PageQuery PageQueryOf(Args &args) {
    ffi::PageQuery query{};
    query.order = PageOrder(args.Optional("order"));
    if (const auto *descending = args.Optional("descending")) {
        query.descending = Boolean(*descending, "descending");
    }
    const auto *limit = args.Optional("limit");
    query.limit       = limit != nullptr ? Unsigned32(*limit, "limit") : kDefaultPageLimit;
    if (const auto *cursor = args.Optional("cursor")) {
        query.has_cursor = true;
        query.cursor     = RustBytes(TextBytes(Text(*cursor, "cursor")));
    }
    return query;
}

// The query of one page of a list of named entities, which `name` filters.
ffi::NamedPageQuery NamedPageQueryOf(Args &args) {
    ffi::NamedPageQuery query{};
    query.page = PageQueryOf(args);
    if (const auto *name = args.Optional("name")) {
        query.has_name = true;
        query.name     = RustBytes(TextBytes(Text(*name, "name")));
    }
    return query;
}

Json GetStreamsPage(const ClientCall &call, Args &args) {
    auto query = NamedPageQueryOf(args);
    args.Finish();
    const auto page = Sdk([&](ffi::ErrorInfo &info) { return call.client.get_streams_page(std::move(query), info); });
    return PageJson(page, StreamJson);
}

Json CreateStream(const ClientCall &call, Args &args) {
    const auto name = Text(args.Required("name"), "name");
    ffi::StreamCreateOptions options{};
    if (const auto *key = args.Optional("encryption_key_hex")) {
        options.has_encryption_key = true;
        options.encryption_key     = RustBytes(FromHex(Text(*key, "encryption_key_hex")));
    }
    args.Finish();
    return StreamDetailsJson(
        Sdk([&](ffi::ErrorInfo &info) { return call.client.create_stream(name, std::move(options), info); }));
}

Json UpdateStream(const ClientCall &call, Args &args) {
    auto stream = Identifier(args.Required("stream_id"));
    ffi::StreamUpdateOptions options{};
    if (const auto *name = args.Optional("name")) {
        options.has_name = true;
        options.name     = Text(*name, "name");
    }
    // Raw reset names go to the server, which decides, as in the Rust and Go agents.
    options.raw_reset = ResetKeys(args.Optional("reset"));
    args.Finish();
    Sdk([&](ffi::ErrorInfo &info) { call.client.update_stream(std::move(stream), std::move(options), info); });
    return nullptr;
}

Json DeleteStream(const ClientCall &call, Args &args) {
    auto stream = Identifier(args.Required("stream_id"));
    args.Finish();
    Sdk([&](ffi::ErrorInfo &info) { call.client.delete_stream(std::move(stream), info); });
    return nullptr;
}

Json GetTopic(const ClientCall &call, Args &args) {
    auto stream = Identifier(args.Required("stream_id"));
    auto topic  = Identifier(args.Required("topic_id"));
    args.Finish();
    const auto found =
        Sdk([&](ffi::ErrorInfo &info) { return call.client.get_topic(std::move(stream), std::move(topic), info); });
    return found.empty() ? Json(nullptr) : TopicDetailsJson(found[0]);
}

Json GetTopics(const ClientCall &call, Args &args) {
    auto stream = Identifier(args.Required("stream_id"));
    args.Finish();
    const auto topics = Sdk([&](ffi::ErrorInfo &info) { return call.client.get_topics(std::move(stream), info); });
    auto view         = Json::array();
    for (const auto &topic : topics) {
        view.push_back(TopicJson(topic));
    }
    return view;
}

Json GetTopicsPage(const ClientCall &call, Args &args) {
    auto stream = Identifier(args.Required("stream_id"));
    auto query  = NamedPageQueryOf(args);
    args.Finish();
    const auto page = Sdk(
        [&](ffi::ErrorInfo &info) { return call.client.get_topics_page(std::move(stream), std::move(query), info); });
    return PageJson(page, TopicJson);
}

template <typename Options>
void SetTopicSettings(Options &options, Args &args) {
    if (const auto *expiry = args.Optional("message_expiry")) {
        const auto [kind, value]     = Expiry(*expiry);
        options.has_message_expiry   = true;
        options.message_expiry_kind  = kind;
        options.message_expiry_value = value;
    }
    if (const auto *size = args.Optional("max_topic_size")) {
        options.has_max_topic_size = true;
        options.max_topic_size     = TopicSize(*size);
    }
}

Json CreateTopic(const ClientCall &call, Args &args) {
    auto stream     = Identifier(args.Required("stream_id"));
    const auto name = Text(args.Required("name"), "name");
    ffi::TopicCreateOptions options{};
    if (const auto *count = args.Optional("partitions_count")) {
        options.has_partitions_count = true;
        options.partitions_count     = Unsigned32(*count, "partitions_count");
    }
    SetTopicSettings(options, args);
    args.Finish();
    return TopicDetailsJson(Sdk([&](ffi::ErrorInfo &info) {
        return call.client.create_topic(std::move(stream), name, std::move(options), info);
    }));
}

Json UpdateTopic(const ClientCall &call, Args &args) {
    auto stream = Identifier(args.Required("stream_id"));
    auto topic  = Identifier(args.Required("topic_id"));
    ffi::TopicUpdateOptions options{};
    if (const auto *name = args.Optional("name")) {
        options.has_name = true;
        options.name     = Text(*name, "name");
    }
    SetTopicSettings(options, args);
    options.raw_reset = ResetKeys(args.Optional("reset"));
    args.Finish();
    Sdk([&](ffi::ErrorInfo &info) {
        call.client.update_topic(std::move(stream), std::move(topic), std::move(options), info);
    });
    return nullptr;
}

Json DeleteTopic(const ClientCall &call, Args &args) {
    auto stream = Identifier(args.Required("stream_id"));
    auto topic  = Identifier(args.Required("topic_id"));
    args.Finish();
    Sdk([&](ffi::ErrorInfo &info) { call.client.delete_topic(std::move(stream), std::move(topic), info); });
    return nullptr;
}

Json CreatePartitions(const ClientCall &call, Args &args) {
    auto stream      = Identifier(args.Required("stream_id"));
    auto topic       = Identifier(args.Required("topic_id"));
    const auto count = Unsigned32(args.Required("partitions_count"), "partitions_count");
    args.Finish();
    Sdk([&](ffi::ErrorInfo &info) { call.client.create_partitions(std::move(stream), std::move(topic), count, info); });
    return nullptr;
}

Json DeletePartitions(const ClientCall &call, Args &args) {
    auto stream      = Identifier(args.Required("stream_id"));
    auto topic       = Identifier(args.Required("topic_id"));
    const auto count = Unsigned32(args.Required("partitions_count"), "partitions_count");
    args.Finish();
    Sdk([&](ffi::ErrorInfo &info) { call.client.delete_partitions(std::move(stream), std::move(topic), count, info); });
    return nullptr;
}

Json DeleteSegments(const ClientCall &call, Args &args) {
    auto stream          = Identifier(args.Required("stream_id"));
    auto topic           = Identifier(args.Required("topic_id"));
    const auto partition = Unsigned32(args.Required("partition_id"), "partition_id");
    const auto count     = Unsigned32(args.Required("segments_count"), "segments_count");
    args.Finish();
    Sdk([&](ffi::ErrorInfo &info) {
        call.client.delete_segments(std::move(stream), std::move(topic), partition, count, info);
    });
    return nullptr;
}

Json GetPartitionsPage(const ClientCall &call, Args &args) {
    auto stream = Identifier(args.Required("stream_id"));
    auto topic  = Identifier(args.Required("topic_id"));
    auto query  = PageQueryOf(args);
    args.Finish();
    const auto page = Sdk([&](ffi::ErrorInfo &info) {
        return call.client.get_partitions_page(std::move(stream), std::move(topic), std::move(query), info);
    });
    return PageJson(page, PartitionJson);
}

Json SendMessages(const ClientCall &call, Args &args) {
    auto stream       = Identifier(args.Required("stream_id"));
    auto topic        = Identifier(args.Required("topic_id"));
    auto partitioning = Partitioning(args.Required("partitioning"));
    auto messages     = Messages(args.Required("messages"));
    args.Finish();
    Sdk([&](ffi::ErrorInfo &info) {
        call.client.send_messages(std::move(stream), std::move(topic), partitioning.kind, std::move(partitioning.value),
                                  std::move(messages), info);
    });
    return nullptr;
}

Json PollMessages(const ClientCall &call, Args &args) {
    auto stream           = Identifier(args.Required("stream_id"));
    auto topic            = Identifier(args.Required("topic_id"));
    const auto partition  = Unsigned32(args.Required("partition_id"), "partition_id");
    auto consumer         = Consumer(args.Optional("consumer"));
    auto strategy         = Strategy(args.Required("strategy"));
    auto options          = PollOptionsOf(args);
    options.count         = Unsigned32(args.Required("count"), "count");
    const auto *min_count = args.Optional("min_count");
    options.min_count     = min_count != nullptr ? Unsigned32(*min_count, "min_count") : kDefaultMinCount;
    args.Finish();
    // A poll runs as a PendingPoll, so a cancel drops its request as the SDK documents, which also cancels a poll
    // that waits on the server.
    auto polled = call.cancelled.Poll([&] {
        return Sdk([&](ffi::ErrorInfo &) {
            return call.client.start_poll_messages(std::move(stream), std::move(topic), partition, std::move(consumer),
                                                   std::move(strategy), options);
        });
    });
    auto view   = PolledJson(*polled);
    // A cancel that the agent answered while the batch converted leaves the checkpoints alone.
    call.cancelled.RunRead([&] { call.last_poll.Keep(std::move(polled)); });
    return view;
}

Json CreateConsumerGroup(const ClientCall &call, Args &args) {
    auto stream     = Identifier(args.Required("stream_id"));
    auto topic      = Identifier(args.Required("topic_id"));
    const auto name = Text(args.Required("name"), "name");
    args.Finish();
    return GroupJson(Sdk([&](ffi::ErrorInfo &info) {
        return call.client.create_consumer_group(std::move(stream), std::move(topic), name, info);
    }));
}

Json GetConsumerGroup(const ClientCall &call, Args &args) {
    auto stream = Identifier(args.Required("stream_id"));
    auto topic  = Identifier(args.Required("topic_id"));
    auto group  = Identifier(args.Required("group_id"));
    args.Finish();
    const auto found = Sdk([&](ffi::ErrorInfo &info) {
        return call.client.get_consumer_group(std::move(stream), std::move(topic), std::move(group), info);
    });
    return found.empty() ? Json(nullptr) : GroupJson(found[0]);
}

Json DeleteConsumerGroup(const ClientCall &call, Args &args) {
    auto stream = Identifier(args.Required("stream_id"));
    auto topic  = Identifier(args.Required("topic_id"));
    auto group  = Identifier(args.Required("group_id"));
    args.Finish();
    Sdk([&](ffi::ErrorInfo &info) {
        call.client.delete_consumer_group(std::move(stream), std::move(topic), std::move(group), info);
    });
    return nullptr;
}

// The consumer offset calls of the bridge read the partition u32::MAX as no partition, and the server then uses
// partition 0, so the SDK cannot name that partition.
std::uint32_t OffsetPartition(const Json &value) {
    const auto partition = Unsigned32(value, "partition_id");
    if (partition == std::numeric_limits<std::uint32_t>::max()) {
        throw Unsupported("the partition_id " + std::to_string(partition) + ", which the bridge reads as no partition");
    }
    return partition;
}

Json StoreConsumerOffset(const ClientCall &call, Args &args) {
    auto stream          = Identifier(args.Required("stream_id"));
    auto topic           = Identifier(args.Required("topic_id"));
    const auto partition = OffsetPartition(args.Required("partition_id"));
    auto consumer        = Consumer(&args.Required("consumer"));
    const auto offset    = WireUnsigned(args.Required("offset"), "offset");
    args.Finish();
    Sdk([&](ffi::ErrorInfo &info) {
        call.client.store_consumer_offset(std::move(stream), std::move(topic), partition, std::move(consumer), offset,
                                          info);
    });
    return nullptr;
}

Json GetConsumerOffset(const ClientCall &call, Args &args) {
    auto stream          = Identifier(args.Required("stream_id"));
    auto topic           = Identifier(args.Required("topic_id"));
    const auto partition = OffsetPartition(args.Required("partition_id"));
    auto consumer        = Consumer(&args.Required("consumer"));
    args.Finish();
    const auto found = Sdk([&](ffi::ErrorInfo &info) {
        return call.client.get_consumer_offset(std::move(stream), std::move(topic), partition, std::move(consumer),
                                               info);
    });
    return found.empty() ? Json(nullptr) : ConsumerOffsetJson(found[0]);
}

Json DeleteConsumerOffset(const ClientCall &call, Args &args) {
    auto stream          = Identifier(args.Required("stream_id"));
    auto topic           = Identifier(args.Required("topic_id"));
    const auto partition = OffsetPartition(args.Required("partition_id"));
    auto consumer        = Consumer(&args.Required("consumer"));
    args.Finish();
    Sdk([&](ffi::ErrorInfo &info) {
        call.client.delete_consumer_offset(std::move(stream), std::move(topic), partition, std::move(consumer), info);
    });
    return nullptr;
}

// `{message: index}`, a message of the last poll_messages answer of the client.
rust::Box<ffi::Checkpoint> CheckpointOf(const ClientCall &call, const Json &value) {
    Args checkpoint(value);
    const auto message = Unsigned32(checkpoint.Required("message"), "message");
    checkpoint.Finish();
    auto found = call.last_poll.CheckpointAt(message);
    if (!found) {
        throw AgentFailure("the last poll of the client has no message " + std::to_string(message));
    }
    return std::move(*found);
}

Json StoreConsumerPosition(const ClientCall &call, Args &args) {
    auto stream           = Identifier(args.Required("stream_id"));
    auto topic            = Identifier(args.Required("topic_id"));
    auto consumer         = Consumer(&args.Required("consumer"));
    const auto checkpoint = CheckpointOf(call, args.Required("checkpoint"));
    args.Finish();
    Sdk([&](ffi::ErrorInfo &info) {
        call.client.store_consumer_position(std::move(stream), std::move(topic), std::move(consumer), *checkpoint,
                                            info);
    });
    return nullptr;
}

Json DeleteConsumerPosition(const ClientCall &call, Args &args) {
    auto stream           = Identifier(args.Required("stream_id"));
    auto topic            = Identifier(args.Required("topic_id"));
    auto consumer         = Consumer(&args.Required("consumer"));
    const auto checkpoint = CheckpointOf(call, args.Required("checkpoint"));
    args.Finish();
    Sdk([&](ffi::ErrorInfo &info) {
        call.client.delete_consumer_position(std::move(stream), std::move(topic), std::move(consumer), *checkpoint,
                                             info);
    });
    return nullptr;
}

Json GetConsumerGroups(const ClientCall &call, Args &args) {
    auto stream = Identifier(args.Required("stream_id"));
    auto topic  = Identifier(args.Required("topic_id"));
    args.Finish();
    const auto groups = Sdk([&](ffi::ErrorInfo &info) {
        return call.client.get_consumer_groups(std::move(stream), std::move(topic), info);
    });
    auto view         = Json::array();
    for (const auto &group : groups) {
        view.push_back(GroupSummaryJson(group));
    }
    return view;
}

Json GetConsumerGroupsPage(const ClientCall &call, Args &args) {
    auto stream = Identifier(args.Required("stream_id"));
    auto topic  = Identifier(args.Required("topic_id"));
    auto query  = NamedPageQueryOf(args);
    args.Finish();
    const auto page = Sdk([&](ffi::ErrorInfo &info) {
        return call.client.get_consumer_groups_page(std::move(stream), std::move(topic), std::move(query), info);
    });
    return PageJson(page, GroupSummaryJson);
}

Json JoinConsumerGroup(const ClientCall &call, Args &args) {
    auto stream = Identifier(args.Required("stream_id"));
    auto topic  = Identifier(args.Required("topic_id"));
    auto group  = Identifier(args.Required("group_id"));
    args.Finish();
    Sdk([&](ffi::ErrorInfo &info) {
        call.client.join_consumer_group(std::move(stream), std::move(topic), std::move(group), info);
    });
    return nullptr;
}

Json LeaveConsumerGroup(const ClientCall &call, Args &args) {
    auto stream = Identifier(args.Required("stream_id"));
    auto topic  = Identifier(args.Required("topic_id"));
    auto group  = Identifier(args.Required("group_id"));
    args.Finish();
    Sdk([&](ffi::ErrorInfo &info) {
        call.client.leave_consumer_group(std::move(stream), std::move(topic), std::move(group), info);
    });
    return nullptr;
}

Json BuildReader(const ClientCall &call, Args &args) {
    auto stream   = Identifier(args.Required("stream_id"));
    auto topic    = Identifier(args.Required("topic_id"));
    auto consumer = Consumer(args.Optional("consumer"));
    ffi::ReaderOptions options{};
    if (const auto *partitions = args.Optional("partitions")) {
        if (!partitions->is_array()) {
            throw AgentFailure("arguments: partitions cannot be " + partitions->dump());
        }
        for (const auto &partition : *partitions) {
            options.partitions.push_back(Unsigned32(partition, "partition"));
        }
    }
    const auto *start        = args.Optional("start");
    options.has_start        = true;
    options.start            = start != nullptr ? Strategy(*start) : Strategy("next");
    options.has_poll_options = true;
    options.poll_options     = PollOptionsOf(args);
    args.Finish();
    if (call.save_as.empty()) {
        throw AgentFailure("build_reader needs save_as");
    }
    auto reader = Sdk([&](ffi::ErrorInfo &info) {
        return call.client.reader(std::move(stream), std::move(topic), std::move(consumer), std::move(options), info);
    });
    call.agent.KeepReader(call.save_as, std::move(reader), call.cancelled);
    return nullptr;
}

Json BuildConsumer(const ClientCall &call, Args &args) {
    auto stream      = Identifier(args.Required("stream_id"));
    auto topic       = Identifier(args.Required("topic_id"));
    const auto group = Text(args.Required("group"), "group");
    ffi::ConsumerOptions options{};
    options.has_poll_options    = true;
    options.poll_options        = PollOptionsOf(args);
    const auto *count           = args.Optional("count");
    options.poll_options.count  = count != nullptr ? Unsigned32(*count, "count") : kDefaultConsumerCount;
    options.do_not_create_group = true;
    args.Finish();
    if (call.save_as.empty()) {
        throw AgentFailure("build_consumer needs save_as");
    }
    auto consumer = Sdk([&](ffi::ErrorInfo &info) {
        return call.client.consumer(group, std::move(stream), std::move(topic), true, std::move(options), info);
    });
    call.agent.KeepConsumer(call.save_as, std::move(consumer), call.cancelled);
    return nullptr;
}

Json ResolveOperation(const ClientCall &call, Args &args) {
    const auto operation = WireUnsigned(args.Required("operation_id"), "operation_id");
    const auto *deadline = args.Optional("deadline_ms");
    const auto budget    = deadline != nullptr ? MillisAsMicros(*deadline, "deadline_ms") : kDefaultResolveMicros;
    args.Finish();
    Sdk([&](ffi::ErrorInfo &info) { call.client.resolve_operation(operation, budget, info); });
    return nullptr;
}

Json AbandonOperation(const ClientCall &call, Args &args) {
    const auto operation = WireUnsigned(args.Required("operation_id"), "operation_id");
    args.Finish();
    Sdk([&](ffi::ErrorInfo &info) { call.client.abandon_operation(operation, info); });
    return nullptr;
}

rust::Vec<std::uint8_t> RawPayload(Args &args) {
    const auto *payload = args.Optional("payload_hex");
    return RustBytes(payload != nullptr ? FromHex(Text(*payload, "payload_hex")) : std::vector<std::uint8_t>());
}

Json SendBinaryRequest(const ClientCall &call, Args &args) {
    const auto code = Unsigned32(args.Required("code"), "code");
    auto payload    = RawPayload(args);
    args.Finish();
    const auto reply =
        Sdk([&](ffi::ErrorInfo &info) { return call.client.send_binary_request(code, std::move(payload), info); });
    return {{"payload_hex", Hex(reply)}};
}

Json SendBinaryRequestToReplica(const ClientCall &call, Args &args) {
    const auto code    = Unsigned32(args.Required("code"), "code");
    auto payload       = RawPayload(args);
    const auto replica = Unsigned8(args.Required("replica"), "replica");
    args.Finish();
    const auto reply = Sdk([&](ffi::ErrorInfo &info) {
        return call.client.send_binary_request_to_replica(code, std::move(payload), replica, info);
    });
    return {{"payload_hex", Hex(reply)}};
}

Json DescribeOptions(const ClientCall &call, Args &args) {
    const auto scope = Text(args.Required("scope"), "scope");
    args.Finish();
    if (scope != "stream" && scope != "topic" && scope != "user") {
        throw AgentFailure("arguments: an unknown scope " + scope);
    }
    const auto specs = Sdk([&](ffi::ErrorInfo &info) { return call.client.describe_options(scope, info); });
    auto view        = Json::array();
    for (const auto &spec : specs) {
        view.push_back(OptionSpecJson(spec));
    }
    return view;
}

Json GetMe(const ClientCall &call, Args &args) {
    args.Finish();
    return ClientDetailsJson(Sdk([&](ffi::ErrorInfo &info) { return call.client.get_me(info); }));
}

Json GetClient(const ClientCall &call, Args &args) {
    const auto client_id = Unsigned32(args.Required("client_id"), "client_id");
    args.Finish();
    const auto found = Sdk([&](ffi::ErrorInfo &info) { return call.client.get_client(client_id, info); });
    return found.empty() ? Json(nullptr) : ClientDetailsJson(found[0]);
}

Json GetClients(const ClientCall &call, Args &args) {
    args.Finish();
    const auto clients = Sdk([&](ffi::ErrorInfo &info) { return call.client.get_clients(info); });
    auto view          = Json::array();
    for (const auto &client : clients) {
        view.push_back(ClientJson(client));
    }
    return view;
}

Json GetStats(const ClientCall &call, Args &args) {
    args.Finish();
    return StatsJson(Sdk([&](ffi::ErrorInfo &info) { return call.client.get_stats(info); }));
}

Json Snapshot(const ClientCall &call, Args &args) {
    const auto compression = SnapshotCompression(args.Required("compression"));
    auto types             = SnapshotTypes(args.Required("snapshot_types"));
    args.Finish();
    const auto archive =
        Sdk([&](ffi::ErrorInfo &info) { return call.client.snapshot(compression, std::move(types), info); });
    return {{"payload_hex", Hex(archive)}};
}

Json CreateUser(const ClientCall &call, Args &args) {
    const auto username    = Text(args.Required("username"), "username");
    const auto password    = Text(args.Required("password"), "password");
    const auto *status     = args.Optional("status");
    const auto *granted    = args.Optional("permissions");
    const auto user_status = status != nullptr ? UserStatus(*status) : ffi::UserStatus::Active;
    auto permissions       = granted != nullptr ? Permissions(*granted) : ffi::Permissions{};
    args.Finish();
    ffi::UserCreateOptions options{};
    return UserJson(Sdk([&](ffi::ErrorInfo &info) {
        return call.client.create_user(username, password, user_status, granted != nullptr, std::move(permissions),
                                       std::move(options), info);
    }));
}

Json GetUser(const ClientCall &call, Args &args) {
    auto user = Identifier(args.Required("user_id"));
    args.Finish();
    const auto found = Sdk([&](ffi::ErrorInfo &info) { return call.client.get_user(std::move(user), info); });
    return found.empty() ? Json(nullptr) : UserJson(found[0]);
}

Json UpdateUser(const ClientCall &call, Args &args) {
    auto user = Identifier(args.Required("user_id"));
    ffi::UserUpdateOptions options{};
    options.status = ffi::UserStatus::Active;
    if (const auto *username = args.Optional("username")) {
        options.has_username = true;
        options.username     = Text(*username, "username");
    }
    if (const auto *status = args.Optional("status")) {
        options.has_status = true;
        options.status     = UserStatus(*status);
    }
    args.Finish();
    Sdk([&](ffi::ErrorInfo &info) { call.client.update_user(std::move(user), std::move(options), info); });
    return nullptr;
}

Json DeleteUser(const ClientCall &call, Args &args) {
    auto user = Identifier(args.Required("user_id"));
    args.Finish();
    Sdk([&](ffi::ErrorInfo &info) { call.client.delete_user(std::move(user), info); });
    return nullptr;
}

Json GetUsers(const ClientCall &call, Args &args) {
    args.Finish();
    const auto users = Sdk([&](ffi::ErrorInfo &info) { return call.client.get_users(info); });
    auto view        = Json::array();
    for (const auto &user : users) {
        view.push_back(UserSummaryJson(user));
    }
    return view;
}

Json GetUsersPage(const ClientCall &call, Args &args) {
    auto query = NamedPageQueryOf(args);
    args.Finish();
    const auto page = Sdk([&](ffi::ErrorInfo &info) { return call.client.get_users_page(std::move(query), info); });
    return PageJson(page, UserSummaryJson);
}

Json UpdatePermissions(const ClientCall &call, Args &args) {
    auto user           = Identifier(args.Required("user_id"));
    const auto *granted = args.Optional("permissions");
    auto permissions    = granted != nullptr ? Permissions(*granted) : ffi::Permissions{};
    args.Finish();
    Sdk([&](ffi::ErrorInfo &info) {
        call.client.update_permissions(std::move(user), granted != nullptr, std::move(permissions), info);
    });
    return nullptr;
}

Json ChangePassword(const ClientCall &call, Args &args) {
    auto user                   = Identifier(args.Required("user_id"));
    const auto current_password = Text(args.Required("current_password"), "current_password");
    const auto new_password     = Text(args.Required("new_password"), "new_password");
    args.Finish();
    Sdk([&](ffi::ErrorInfo &info) {
        call.client.change_password(std::move(user), current_password, new_password, info);
    });
    return nullptr;
}

Json GetPersonalAccessTokens(const ClientCall &call, Args &args) {
    args.Finish();
    const auto tokens = Sdk([&](ffi::ErrorInfo &info) { return call.client.get_personal_access_tokens(info); });
    auto view         = Json::array();
    for (const auto &token : tokens) {
        view.push_back(PersonalAccessTokenJson(token));
    }
    return view;
}

Json CreatePersonalAccessToken(const ClientCall &call, Args &args) {
    const auto name   = Text(args.Required("name"), "name");
    const auto expiry = Expiry(args.Required("expiry"));
    args.Finish();
    const auto token = Sdk([&](ffi::ErrorInfo &info) {
        return call.client.create_personal_access_token(name, expiry.kind, expiry.value, info);
    });
    return {{"token", std::string(token)}};
}

Json DeletePersonalAccessToken(const ClientCall &call, Args &args) {
    const auto name = Text(args.Required("name"), "name");
    args.Finish();
    Sdk([&](ffi::ErrorInfo &info) { call.client.delete_personal_access_token(name, info); });
    return nullptr;
}

Json LoginWithPersonalAccessToken(const ClientCall &call, Args &args) {
    const auto token = Text(args.Required("token"), "token");
    args.Finish();
    const auto login =
        Sdk([&](ffi::ErrorInfo &info) { return call.client.login_with_personal_access_token(token, info); });
    return {{"user_id", login.user_id}};
}

Json GetMetadataChanges(const ClientCall &call, Args &args) {
    ffi::MetadataChangesQuery query{};
    SetStart(query, args.Required("start"));
    query.groups      = Groups(args.Optional("groups"));
    const auto *limit = args.Optional("limit");
    query.limit       = limit != nullptr ? Unsigned32(*limit, "limit") : kDefaultMetadataLimit;
    args.Finish();
    return MetadataChangesJson(
        Sdk([&](ffi::ErrorInfo &info) { return call.client.get_metadata_changes(std::move(query), info); }));
}

const char *ClusterName(ffi::ClusterObserverRole value) {
    switch (value) {
        case ffi::ClusterObserverRole::Unknown:
            return "unknown";
        case ffi::ClusterObserverRole::Primary:
            return "primary";
        case ffi::ClusterObserverRole::Backup:
            return "backup";
        case ffi::ClusterObserverRole::Learner:
            return "learner";
    }
    throw AgentFailure("result: unknown ClusterObserverRole");
}

const char *ClusterName(ffi::ClusterReachability value) {
    switch (value) {
        case ffi::ClusterReachability::Unknown:
            return "unknown";
        case ffi::ClusterReachability::Reachable:
            return "reachable";
        case ffi::ClusterReachability::Unreachable:
            return "unreachable";
    }
    throw AgentFailure("result: unknown ClusterReachability");
}

const char *ClusterName(ffi::ClusterMemberIntent value) {
    switch (value) {
        case ffi::ClusterMemberIntent::Voter:
            return "voter";
        case ffi::ClusterMemberIntent::Learner:
            return "learner";
    }
    throw AgentFailure("result: unknown ClusterMemberIntent");
}

const char *ClusterName(ffi::ClusterCommittedRole value) {
    switch (value) {
        case ffi::ClusterCommittedRole::None:
            return "none";
        case ffi::ClusterCommittedRole::Voter:
            return "voter";
        case ffi::ClusterCommittedRole::Learner:
            return "learner";
    }
    throw AgentFailure("result: unknown ClusterCommittedRole");
}

const char *ClusterName(ffi::ClusterActivationBlockerReason value) {
    switch (value) {
        case ffi::ClusterActivationBlockerReason::Readiness:
            return "readiness";
        case ffi::ClusterActivationBlockerReason::DurableCrossing:
            return "durable_crossing";
    }
    throw AgentFailure("result: unknown ClusterActivationBlockerReason");
}

const char *ClusterName(ffi::ClusterPlacementPhase value) {
    switch (value) {
        case ffi::ClusterPlacementPhase::AwaitingMetadataMembership:
            return "awaiting_metadata_membership";
        case ffi::ClusterPlacementPhase::Moving:
            return "moving";
        case ffi::ClusterPlacementPhase::Completed:
            return "completed";
        case ffi::ClusterPlacementPhase::Cancelled:
            return "cancelled";
        case ffi::ClusterPlacementPhase::Maintaining:
            return "maintaining";
    }
    throw AgentFailure("result: unknown ClusterPlacementPhase");
}

const char *ClusterName(ffi::ClusterOperationChoice value) {
    switch (value) {
        case ffi::ClusterOperationChoice::Cancel:
            return "cancel";
        case ffi::ClusterOperationChoice::Wait:
            return "wait";
        case ffi::ClusterOperationChoice::AddNode:
            return "add_node";
        case ffi::ClusterOperationChoice::RestoreNode:
            return "restore_node";
    }
    throw AgentFailure("result: unknown ClusterOperationChoice");
}

const char *ClusterName(ffi::ClusterGroupMovePhase value) {
    switch (value) {
        case ffi::ClusterGroupMovePhase::Planned:
            return "planned";
        case ffi::ClusterGroupMovePhase::Staging:
            return "staging";
        case ffi::ClusterGroupMovePhase::CutCommitted:
            return "cut_committed";
        case ffi::ClusterGroupMovePhase::Confirmed:
            return "confirmed";
        case ffi::ClusterGroupMovePhase::Completed:
            return "completed";
        case ffi::ClusterGroupMovePhase::Abandoned:
            return "abandoned";
    }
    throw AgentFailure("result: unknown ClusterGroupMovePhase");
}

const char *ClusterName(ffi::ClusterOperationKind value) {
    switch (value) {
        case ffi::ClusterOperationKind::Admission:
            return "admission";
        case ffi::ClusterOperationKind::PartitionMove:
            return "partition_move";
        case ffi::ClusterOperationKind::Evacuation:
            return "evacuation";
        case ffi::ClusterOperationKind::Redistribution:
            return "redistribution";
        case ffi::ClusterOperationKind::Replacement:
            return "replacement";
        case ffi::ClusterOperationKind::Maintenance:
            return "maintenance";
        case ffi::ClusterOperationKind::MetadataMembership:
            return "metadata_membership";
        case ffi::ClusterOperationKind::Unknown:
            return "unknown";
        case ffi::ClusterOperationKind::ReleaseActivation:
            return "release_activation";
    }
    throw AgentFailure("result: unknown ClusterOperationKind");
}

const char *ClusterName(ffi::ClusterOperationState value) {
    switch (value) {
        case ffi::ClusterOperationState::Pending:
            return "pending";
        case ffi::ClusterOperationState::Bound:
            return "bound";
        case ffi::ClusterOperationState::Cancelled:
            return "cancelled";
        case ffi::ClusterOperationState::Expired:
            return "expired";
        case ffi::ClusterOperationState::InProgress:
            return "in_progress";
        case ffi::ClusterOperationState::Completed:
            return "completed";
        case ffi::ClusterOperationState::Abandoned:
            return "abandoned";
    }
    throw AgentFailure("result: unknown ClusterOperationState");
}

const char *ClusterName(ffi::ClusterOperationBlocker value) {
    switch (value) {
        case ffi::ClusterOperationBlocker::None:
            return "none";
        case ffi::ClusterOperationBlocker::AwaitingJoiner:
            return "awaiting_joiner";
        case ffi::ClusterOperationBlocker::Expired:
            return "expired";
        case ffi::ClusterOperationBlocker::NoEligibleDestination:
            return "no_eligible_destination";
        case ffi::ClusterOperationBlocker::FailureBudget:
            return "failure_budget";
        case ffi::ClusterOperationBlocker::GroupBusy:
            return "group_busy";
        case ffi::ClusterOperationBlocker::AwaitingMetadataMembership:
            return "awaiting_metadata_membership";
        case ffi::ClusterOperationBlocker::AwaitingMoves:
            return "awaiting_moves";
        case ffi::ClusterOperationBlocker::StorageUnknown:
            return "storage_unknown";
        case ffi::ClusterOperationBlocker::HistoryFull:
            return "history_full";
        case ffi::ClusterOperationBlocker::PrimaryDuties:
            return "primary_duties";
        case ffi::ClusterOperationBlocker::UnavailableVoter:
            return "unavailable_voter";
        case ffi::ClusterOperationBlocker::RackLoss:
            return "rack_loss";
        case ffi::ClusterOperationBlocker::UniqueRepairSource:
            return "unique_repair_source";
        case ffi::ClusterOperationBlocker::StoreDuty:
            return "store_duty";
        case ffi::ClusterOperationBlocker::ConfigurationEpochExhausted:
            return "configuration_epoch_exhausted";
    }
    throw AgentFailure("result: unknown ClusterOperationBlocker");
}

Json ClusterJson(const ffi::ClusterNodeEndpoint &value) {
    auto result         = Json::object();
    result["name"]      = std::string(value.name);
    result["ip"]        = std::string(value.ip);
    result["tcp"]       = value.tcp;
    result["quic"]      = value.quic;
    result["http"]      = value.http;
    result["websocket"] = value.websocket;
    result["replica"]   = value.replica;
    return result;
}

Json ClusterJson(const ffi::ClusterObservation &value) {
    auto result                   = Json::object();
    result["observer"]            = value.observer;
    result["observer_role"]       = ClusterName(value.observer_role);
    result["metadata_view"]       = value.metadata_view;
    result["configuration_epoch"] = std::to_string(value.configuration_epoch);
    result["served_at"]           = std::to_string(value.served_at);
    return result;
}

Json ClusterJson(const ffi::MemberObservation &value) {
    auto result            = Json::object();
    result["reachability"] = ClusterName(value.reachability);
    result["ready"]        = value.ready;
    if (!value.answer_age.empty()) {
        result["answer_age"] = std::to_string(value.answer_age[0]);
    } else {
        result["answer_age"] = nullptr;
    }
    return result;
}

Json ClusterJson(const ffi::ClusterMember &value) {
    auto result        = Json::object();
    result["node_id"]  = value.node_id;
    result["endpoint"] = ClusterJson(value.endpoint);
    if (!value.rack.empty()) {
        result["rack"] = std::string(value.rack[0]);
    } else {
        result["rack"] = nullptr;
    }
    result["intent"]              = ClusterName(value.intent);
    result["committed_role"]      = ClusterName(value.committed_role);
    result["storage_incarnation"] = std::string(value.storage_incarnation);
    result["observation"]         = ClusterJson(value.observation);
    return result;
}

Json ClusterJson(const ffi::ClusterMemberPage &value) {
    auto result     = Json::object();
    result["items"] = Json::array();
    for (const auto &item : value.items) {
        result["items"].push_back(ClusterJson(item));
    }
    if (!value.next.empty()) {
        result["next"] = std::string(value.next[0]);
    }
    return result;
}

Json ClusterJson(const ffi::ClusterMembers &value) {
    auto result           = Json::object();
    result["cluster_id"]  = std::string(value.cluster_id);
    result["revision"]    = std::to_string(value.revision);
    result["observation"] = ClusterJson(value.observation);
    if (!value.active_operation.empty()) {
        result["active_operation"] = std::to_string(value.active_operation[0]);
    } else {
        result["active_operation"] = nullptr;
    }
    result["members"] = ClusterJson(value.members);
    return result;
}

Json ClusterJson(const ffi::ClusterActivationBlocker &value) {
    auto result                   = Json::object();
    result["reason"]              = ClusterName(value.reason);
    result["namespace"]           = std::to_string(value.namespace_id);
    result["incarnation"]         = std::to_string(value.incarnation);
    result["configuration_epoch"] = std::to_string(value.configuration_epoch);
    result["node_id"]             = value.node_id;
    result["storage_incarnation"] = std::string(value.storage_incarnation);
    return result;
}

Json ClusterJson(const ffi::ClusterActivationStatus &value) {
    auto result                 = Json::object();
    result["source_level"]      = value.source_level;
    result["target_level"]      = value.target_level;
    result["groups_total"]      = std::to_string(value.groups_total);
    result["groups_crossed"]    = std::to_string(value.groups_crossed);
    result["used_entries"]      = std::to_string(value.used_entries);
    result["reserved_entries"]  = std::to_string(value.reserved_entries);
    result["remaining_entries"] = std::to_string(value.remaining_entries);
    result["used_bytes"]        = std::to_string(value.used_bytes);
    result["reserved_bytes"]    = std::to_string(value.reserved_bytes);
    result["remaining_bytes"]   = std::to_string(value.remaining_bytes);
    if (!value.blocker.empty()) {
        result["blocker"] = ClusterJson(value.blocker[0]);
    }
    return result;
}

Json ClusterJson(const ffi::ClusterNodeStop &value) {

    if (value.kind == ffi::ClusterNodeStopKind::Removed) {
        return {{"kind", "removed"},
                {"node_id", value.node_id},
                {"incarnation", std::string(value.incarnation)},
                {"decided_op", std::to_string(value.decided_op)}};
    }
    return {{"kind", "assessed"},
            {"node_id", value.node_id},
            {"safe", value.safe},
            {"primaries", value.primaries},
            {"revision", std::to_string(value.revision)}};
}

Json ClusterJson(const ffi::ClusterPlacementStatus &value) {
    auto result                  = Json::object();
    result["phase"]              = ClusterName(value.phase);
    result["operation_revision"] = std::to_string(value.operation_revision);
    result["subject_nodes"]      = Json::array();
    for (const auto &item : value.subject_nodes) {
        result["subject_nodes"].push_back(item);
    }
    result["awaiting_voters"] = Json::array();
    for (const auto &item : value.awaiting_voters) {
        result["awaiting_voters"].push_back(item);
    }
    result["groups_remaining"] = std::to_string(value.groups_remaining);
    result["moves_in_flight"]  = value.moves_in_flight;
    result["moves_started"]    = std::to_string(value.moves_started);
    result["moves_completed"]  = std::to_string(value.moves_completed);
    result["moves_abandoned"]  = std::to_string(value.moves_abandoned);
    result["last_progress_op"] = std::to_string(value.last_progress_op);
    if (!value.blocked_group.empty()) {
        result["blocked_group"] = std::to_string(value.blocked_group[0]);
    } else {
        result["blocked_group"] = nullptr;
    }
    if (!value.blocked_node.empty()) {
        result["blocked_node"] = value.blocked_node[0];
    } else {
        result["blocked_node"] = nullptr;
    }
    result["choices"] = Json::array();
    for (const auto &item : value.choices) {
        result["choices"].push_back(ClusterName(item));
    }
    result["cancellable"] = value.cancellable;
    if (!value.stop.empty()) {
        result["stop"] = ClusterJson(value.stop[0]);
    } else {
        result["stop"] = nullptr;
    }
    return result;
}

Json ClusterJson(const ffi::ClusterMetadataTransition &value) {
    auto result             = Json::object();
    result["phase"]         = ClusterName(value.phase);
    result["target_epoch"]  = std::to_string(value.target_epoch);
    result["source_voters"] = Json::array();
    for (const auto &item : value.source_voters) {
        result["source_voters"].push_back(item);
    }
    result["target_voters"] = Json::array();
    for (const auto &item : value.target_voters) {
        result["target_voters"].push_back(item);
    }
    result["primary_node"] = value.primary_node;
    result["staged_nodes"] = Json::array();
    for (const auto &item : value.staged_nodes) {
        result["staged_nodes"].push_back(item);
    }
    result["cut_op"]     = std::to_string(value.cut_op);
    result["confirm_op"] = std::to_string(value.confirm_op);
    return result;
}

Json ClusterJson(const ffi::ClusterStoreBlocker &value) {

    Json reason = "unverified_root";
    if (value.reason == ffi::ClusterStoreBlockerReason::UnreadableSegment) {
        if (value.start_offset.empty())
            throw AgentFailure("result: missing unreadable segment offset");
        reason = {{"unreadable_segment", {{"start_offset", std::to_string(value.start_offset[0])}}}};
    }
    return {{"node", value.node}, {"reason", std::move(reason)}};
}

Json ClusterJson(const ffi::ClusterGroupMovement &value) {
    auto result            = Json::object();
    result["phase"]        = ClusterName(value.phase);
    result["operation_id"] = std::to_string(value.operation_id);
    result["target_epoch"] = std::to_string(value.target_epoch);
    result["target_nodes"] = Json::array();
    for (const auto &item : value.target_nodes) {
        result["target_nodes"].push_back(item);
    }
    if (!value.primary_node.empty()) {
        result["primary_node"] = value.primary_node[0];
    } else {
        result["primary_node"] = nullptr;
    }
    result["cut_op"]            = std::to_string(value.cut_op);
    result["confirm_op"]        = std::to_string(value.confirm_op);
    result["witnesses_needed"]  = value.witnesses_needed;
    result["witnesses_present"] = Json::array();
    for (const auto &item : value.witnesses_present) {
        result["witnesses_present"].push_back(item);
    }
    result["missing_nodes"] = Json::array();
    for (const auto &item : value.missing_nodes) {
        result["missing_nodes"].push_back(item);
    }
    result["released_nodes"] = Json::array();
    for (const auto &item : value.released_nodes) {
        result["released_nodes"].push_back(item);
    }
    if (!value.store_blocker.empty()) {
        result["store_blocker"] = ClusterJson(value.store_blocker[0]);
    }
    return result;
}

Json ClusterJson(const ffi::ClusterGroupActivation &value) {
    auto result          = Json::object();
    result["barrier_op"] = std::to_string(value.barrier_op);
    result["crossed"]    = value.crossed;
    return result;
}

Json ClusterJson(const ffi::ClusterGroupProgress &value) {
    auto result                = Json::object();
    result["namespace"]        = std::to_string(value.namespace_id);
    result["created_revision"] = std::to_string(value.created_revision);
    result["view"]             = value.view;
    result["commit"]           = std::to_string(value.commit);
    result["age"]              = std::to_string(value.age);
    result["stale"]            = value.stale;
    if (!value.movement.empty()) {
        result["movement"] = ClusterJson(value.movement[0]);
    } else {
        result["movement"] = nullptr;
    }
    if (!value.activation.empty()) {
        result["activation"] = ClusterJson(value.activation[0]);
    }
    return result;
}

Json ClusterJson(const ffi::ClusterGroupPage &value) {
    auto result     = Json::object();
    result["items"] = Json::array();
    for (const auto &item : value.items) {
        result["items"].push_back(ClusterJson(item));
    }
    if (!value.next.empty()) {
        result["next"] = std::string(value.next[0]);
    }
    return result;
}

Json ClusterJson(const ffi::ClusterOperation &value) {
    auto result                 = Json::object();
    result["operation_id"]      = std::to_string(value.operation_id);
    result["request_id"]        = std::string(value.request_id);
    result["kind"]              = ClusterName(value.kind);
    result["state"]             = ClusterName(value.state);
    result["revision"]          = std::to_string(value.revision);
    result["node_id"]           = value.node_id;
    result["created_at"]        = std::to_string(value.created_at);
    result["expires_at"]        = std::to_string(value.expires_at);
    result["updated_op"]        = std::to_string(value.updated_op);
    result["bound_incarnation"] = std::string(value.bound_incarnation);
    result["blocker"]           = ClusterName(value.blocker);
    result["observation"]       = ClusterJson(value.observation);
    if (!value.placement.empty()) {
        result["placement"] = ClusterJson(value.placement[0]);
    } else {
        result["placement"] = nullptr;
    }
    if (!value.metadata.empty()) {
        result["metadata"] = ClusterJson(value.metadata[0]);
    } else {
        result["metadata"] = nullptr;
    }
    if (!value.activation.empty()) {
        result["activation"] = ClusterJson(value.activation[0]);
    }
    result["groups"] = ClusterJson(value.groups);
    return result;
}

Json ClusterJson(const ffi::ClusterMutation &value) {
    auto result            = Json::object();
    result["operation_id"] = std::to_string(value.operation_id);
    result["revision"]     = std::to_string(value.revision);
    result["node_id"]      = value.node_id;
    result["existing"]     = value.existing;
    return result;
}

Json GetClusterIdentity(const ClientCall &call, Args &args) {
    args.Finish();
    const auto identity = Sdk([&](ffi::ErrorInfo &info) { return call.client.get_cluster_identity(info); });
    Json result         = {{"name", std::string(identity.name)}, {"geo_origin", nullptr}, {"cluster_uid", nullptr}};
    if (identity.has_geo_origin)
        result["geo_origin"] = std::string(identity.geo_origin);
    if (identity.has_cluster_uid) {
        std::ostringstream uid;
        uid << std::hex << std::setfill('0') << std::setw(16) << identity.cluster_uid_hi << std::setw(16)
            << identity.cluster_uid_lo;
        result["cluster_uid"] = uid.str();
    }
    return result;
}

Json RetireGeoOrigin(const ClientCall &call, Args &args) {
    const auto origin = Text(args.Required("origin"), "origin");
    args.Finish();
    Sdk([&](ffi::ErrorInfo &info) { call.client.retire_geo_origin(origin, info); });
    return nullptr;
}

Json GetClusterMembersPage(const ClientCall &call, Args &args) {
    auto query = PageQueryOf(args);
    args.Finish();
    return ClusterJson(
        Sdk([&](ffi::ErrorInfo &info) { return call.client.get_cluster_members_page(std::move(query), info); }));
}

Json GetClusterOperation(const ClientCall &call, Args &args) {
    ffi::ClusterOperationSelector selector{};
    const auto &key = args.Required("selector");
    if (key == "active")
        selector.kind = ffi::ClusterSelectorKind::Active;
    else {
        Args fields(key);
        if (const auto *id = fields.Optional("operation")) {
            selector.kind         = ffi::ClusterSelectorKind::Operation;
            selector.operation_id = WireUnsigned(*id, "operation");
        } else {
            selector.kind       = ffi::ClusterSelectorKind::Request;
            selector.request_id = Text(fields.Required("request"), "request");
        }
        fields.Finish();
    }
    auto query = PageQueryOf(args);
    args.Finish();
    return ClusterJson(Sdk([&](ffi::ErrorInfo &info) {
        return call.client.get_cluster_operation(std::move(selector), std::move(query), info);
    }));
}

std::uint16_t ClusterPort(Args &args, std::string_view key) {
    const auto *port  = args.Optional(key);
    const auto number = port ? Unsigned32(*port, key) : 0;
    if (number > 65535)
        throw std::invalid_argument("port out of range");
    return static_cast<std::uint16_t>(number);
}

Json AdmitClusterNode(const ClientCall &call, Args &args) {
    ffi::AdmitClusterNode request{};
    request.request_id        = Text(args.Required("request_id"), "request_id");
    request.expected_revision = WireUnsigned(args.Required("expected_revision"), "expected_revision");
    if (const auto *arg = args.Optional("requested_slot"))
        request.requested_slot.push_back(Unsigned8(*arg, "requested_slot"));
    Args endpoint(args.Required("endpoint"));
    request.endpoint.name      = Text(endpoint.Required("name"), "name");
    request.endpoint.ip        = Text(endpoint.Required("ip"), "ip");
    request.endpoint.tcp       = ClusterPort(endpoint, "tcp");
    request.endpoint.quic      = ClusterPort(endpoint, "quic");
    request.endpoint.http      = ClusterPort(endpoint, "http");
    request.endpoint.websocket = ClusterPort(endpoint, "websocket");
    request.endpoint.replica   = ClusterPort(endpoint, "replica");
    endpoint.Finish();
    if (const auto *arg = args.Optional("rack"))
        request.rack.push_back(Text(*arg, "rack"));
    request.grant_verifier = Text(args.Required("grant_verifier"), "grant_verifier");
    request.expires_at     = WireUnsigned(args.Required("expires_at_us"), "expires_at_us");
    args.Finish();
    return ClusterJson(
        Sdk([&](ffi::ErrorInfo &info) { return call.client.admit_cluster_node(std::move(request), info); }));
}

Json CancelClusterOperation(const ClientCall &call, Args &args) {
    ffi::CancelClusterOperation request{};
    request.request_id        = Text(args.Required("request_id"), "request_id");
    request.expected_revision = WireUnsigned(args.Required("expected_revision"), "expected_revision");
    request.operation_id      = WireUnsigned(args.Required("operation_id"), "operation_id");
    args.Finish();
    return ClusterJson(
        Sdk([&](ffi::ErrorInfo &info) { return call.client.cancel_cluster_operation(std::move(request), info); }));
}

Json MoveClusterPartition(const ClientCall &call, Args &args) {
    ffi::MoveClusterPartition request{};
    request.request_id        = Text(args.Required("request_id"), "request_id");
    request.expected_revision = WireUnsigned(args.Required("expected_revision"), "expected_revision");
    request.stream_id         = Unsigned32(args.Required("stream_id"), "stream_id");
    request.topic_id          = Unsigned32(args.Required("topic_id"), "topic_id");
    request.partition_id      = Unsigned32(args.Required("partition_id"), "partition_id");
    for (const auto &node : args.Required("target_nodes"))
        request.target_nodes.push_back(Unsigned8(node, "target_nodes"));
    request.primary_node = Unsigned8(args.Required("primary_node"), "primary_node");
    args.Finish();
    return ClusterJson(
        Sdk([&](ffi::ErrorInfo &info) { return call.client.move_cluster_partition(std::move(request), info); }));
}

Json EvacuateClusterNode(const ClientCall &call, Args &args) {
    ffi::EvacuateClusterNode request{};
    request.request_id        = Text(args.Required("request_id"), "request_id");
    request.expected_revision = WireUnsigned(args.Required("expected_revision"), "expected_revision");
    request.node_id           = Unsigned8(args.Required("node_id"), "node_id");
    args.Finish();
    return ClusterJson(
        Sdk([&](ffi::ErrorInfo &info) { return call.client.evacuate_cluster_node(std::move(request), info); }));
}

Json RedistributeClusterNodes(const ClientCall &call, Args &args) {
    ffi::RedistributeClusterNodes request{};
    request.request_id        = Text(args.Required("request_id"), "request_id");
    request.expected_revision = WireUnsigned(args.Required("expected_revision"), "expected_revision");
    for (const auto &node : args.Required("node_ids"))
        request.node_ids.push_back(Unsigned8(node, "node_ids"));
    args.Finish();
    return ClusterJson(
        Sdk([&](ffi::ErrorInfo &info) { return call.client.redistribute_cluster_nodes(std::move(request), info); }));
}

Json ReplaceClusterNode(const ClientCall &call, Args &args) {
    ffi::ReplaceClusterNode request{};
    request.request_id        = Text(args.Required("request_id"), "request_id");
    request.expected_revision = WireUnsigned(args.Required("expected_revision"), "expected_revision");
    request.node_id           = Unsigned8(args.Required("node_id"), "node_id");
    request.spare_node_id     = Unsigned8(args.Required("spare_node_id"), "spare_node_id");
    args.Finish();
    return ClusterJson(
        Sdk([&](ffi::ErrorInfo &info) { return call.client.replace_cluster_node(std::move(request), info); }));
}

Json MaintainClusterNode(const ClientCall &call, Args &args) {
    ffi::MaintainClusterNode request{};
    request.request_id        = Text(args.Required("request_id"), "request_id");
    request.expected_revision = WireUnsigned(args.Required("expected_revision"), "expected_revision");
    request.node_id           = Unsigned8(args.Required("node_id"), "node_id");
    args.Finish();
    return ClusterJson(
        Sdk([&](ffi::ErrorInfo &info) { return call.client.maintain_cluster_node(std::move(request), info); }));
}

Json PromoteMetadataVoters(const ClientCall &call, Args &args) {
    ffi::PromoteMetadataVoters request{};
    request.request_id        = Text(args.Required("request_id"), "request_id");
    request.expected_revision = WireUnsigned(args.Required("expected_revision"), "expected_revision");
    for (const auto &node : args.Required("nodes"))
        request.nodes.push_back(Unsigned8(node, "nodes"));
    request.primary_node = Unsigned8(args.Required("primary_node"), "primary_node");
    args.Finish();
    return ClusterJson(
        Sdk([&](ffi::ErrorInfo &info) { return call.client.promote_metadata_voters(std::move(request), info); }));
}

Json RemoveMetadataVoter(const ClientCall &call, Args &args) {
    ffi::RemoveMetadataVoter request{};
    request.request_id        = Text(args.Required("request_id"), "request_id");
    request.expected_revision = WireUnsigned(args.Required("expected_revision"), "expected_revision");
    request.node              = Unsigned8(args.Required("node"), "node");
    request.primary_node      = Unsigned8(args.Required("primary_node"), "primary_node");
    args.Finish();
    return ClusterJson(
        Sdk([&](ffi::ErrorInfo &info) { return call.client.remove_metadata_voter(std::move(request), info); }));
}

Json ActivateRelease(const ClientCall &call, Args &args) {
    ffi::ActivateRelease request{};
    request.request_id        = Text(args.Required("request_id"), "request_id");
    request.expected_revision = WireUnsigned(args.Required("expected_revision"), "expected_revision");
    request.source_level      = Unsigned32(args.Required("source_level"), "source_level");
    request.target_level      = Unsigned32(args.Required("target_level"), "target_level");
    args.Finish();
    return ClusterJson(
        Sdk([&](ffi::ErrorInfo &info) { return call.client.activate_release(std::move(request), info); }));
}

Json GetClusterMetadata(const ClientCall &call, Args &args) {
    args.Finish();
    return ClusterMetadataJson(Sdk([&](ffi::ErrorInfo &info) { return call.client.get_cluster_metadata(info); }));
}

Json GetConnectionInfo(const ClientCall &call, Args &args) {
    args.Finish();
    const auto info = call.client.get_connection_info();
    return {{"server_address", std::string(info.server_address)}};
}

const std::map<std::string, Method, std::less<>> &Methods() {
    static const std::map<std::string, Method, std::less<>> kMethods = {
        {"connect", Connect},
        {"disconnect", Disconnect},
        {"ping", Ping},
        {"login_user", LoginUser},
        {"logout_user", LogoutUser},
        {"get_stream", GetStream},
        {"get_streams", GetStreams},
        {"get_streams_page", GetStreamsPage},
        {"create_stream", CreateStream},
        {"update_stream", UpdateStream},
        {"delete_stream", DeleteStream},
        {"get_topic", GetTopic},
        {"get_topics", GetTopics},
        {"get_topics_page", GetTopicsPage},
        {"create_topic", CreateTopic},
        {"update_topic", UpdateTopic},
        {"delete_topic", DeleteTopic},
        {"create_partitions", CreatePartitions},
        {"delete_partitions", DeletePartitions},
        {"delete_segments", DeleteSegments},
        {"get_partitions_page", GetPartitionsPage},
        {"send_messages", SendMessages},
        {"poll_messages", PollMessages},
        {"create_consumer_group", CreateConsumerGroup},
        {"get_consumer_group", GetConsumerGroup},
        {"delete_consumer_group", DeleteConsumerGroup},
        {"store_consumer_offset", StoreConsumerOffset},
        {"get_consumer_offset", GetConsumerOffset},
        {"delete_consumer_offset", DeleteConsumerOffset},
        {"store_consumer_position", StoreConsumerPosition},
        {"delete_consumer_position", DeleteConsumerPosition},
        {"get_consumer_groups", GetConsumerGroups},
        {"get_consumer_groups_page", GetConsumerGroupsPage},
        {"join_consumer_group", JoinConsumerGroup},
        {"leave_consumer_group", LeaveConsumerGroup},
        {"build_reader", BuildReader},
        {"build_consumer", BuildConsumer},
        {"resolve_operation", ResolveOperation},
        {"abandon_operation", AbandonOperation},
        {"send_binary_request", SendBinaryRequest},
        {"send_binary_request_to_replica", SendBinaryRequestToReplica},
        {"describe_options", DescribeOptions},
        {"get_me", GetMe},
        {"get_client", GetClient},
        {"get_clients", GetClients},
        {"get_stats", GetStats},
        {"snapshot", Snapshot},
        {"create_user", CreateUser},
        {"get_user", GetUser},
        {"update_user", UpdateUser},
        {"delete_user", DeleteUser},
        {"get_users", GetUsers},
        {"get_users_page", GetUsersPage},
        {"update_permissions", UpdatePermissions},
        {"change_password", ChangePassword},
        {"get_personal_access_tokens", GetPersonalAccessTokens},
        {"create_personal_access_token", CreatePersonalAccessToken},
        {"delete_personal_access_token", DeletePersonalAccessToken},
        {"login_with_personal_access_token", LoginWithPersonalAccessToken},
        {"get_metadata_changes", GetMetadataChanges},
        {"get_cluster_metadata", GetClusterMetadata},
        {"get_cluster_identity", GetClusterIdentity},
        {"retire_geo_origin", RetireGeoOrigin},
        {"get_cluster_members_page", GetClusterMembersPage},
        {"get_cluster_operation", GetClusterOperation},
        {"admit_cluster_node", AdmitClusterNode},
        {"cancel_cluster_operation", CancelClusterOperation},
        {"move_cluster_partition", MoveClusterPartition},
        {"evacuate_cluster_node", EvacuateClusterNode},
        {"redistribute_cluster_nodes", RedistributeClusterNodes},
        {"replace_cluster_node", ReplaceClusterNode},
        {"maintain_cluster_node", MaintainClusterNode},
        {"promote_metadata_voters", PromoteMetadataVoters},
        {"remove_metadata_voter", RemoveMetadataVoter},
        {"activate_release", ActivateRelease},
        {"get_connection_info", GetConnectionInfo},
    };
    return kMethods;
}

}  // namespace

Json CallClient(const ClientCall &call, const std::string &method, const Json &args) {
    const auto &methods = Methods();
    const auto found    = methods.find(method);
    if (found == methods.end()) {
        throw Unsupported("the method " + method);
    }
    Args decoded(args);
    return found->second(call, decoded);
}

// The SDK waits for a batch up to a timeout and returns an empty batch when the time runs out. A
// reader never hands over an empty batch otherwise, so the agent waits on, as the Rust reader does.
Json NextBatch(ReaderEntity &reader, const Json &args, const Cancellation &cancelled) {
    Args(args).Finish();
    const auto read = [&]() -> Json {
        const auto batch =
            SdkRead([&](ffi::ReadErrorInfo &info) { return reader.handle->next(kReadSliceMicros, info); });
        return (!batch->is_present() || batch->len() == 0) ? Json() : PolledJson(*batch);
    };
    return reader.reads.Next(read, cancelled);
}

Json NextMessage(ConsumerEntity &consumer, const Json &args, const Cancellation &cancelled) {
    Args(args).Finish();
    const auto read = [&]() -> Json {
        ffi::ReceivedMessageInfo msg_info{};
        const auto received =
            SdkRead([&](ffi::ReadErrorInfo &info) { return consumer.handle->next(kReadSliceMicros, msg_info, info); });
        if (!msg_info.present) {
            return nullptr;
        }
        rust::Vec<ffi::HeaderEntry> headers;
        if (msg_info.header.user_headers_length > 0) {
            headers = received->user_headers();
        }
        return {{"partition_id", msg_info.partition_id},
                {"message", MessageJson(msg_info.header, received->payload(), headers)}};
    };
    return consumer.reads.Next(read, cancelled);
}

}  // namespace agent
