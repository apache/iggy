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

package org.apache.iggy.conformance;

import org.apache.iggy.client.async.reader.ReceivedMessage;
import org.apache.iggy.cluster.ClusterMetadata;
import org.apache.iggy.cluster.ClusterNode;
import org.apache.iggy.cluster.ClusterNodeRole;
import org.apache.iggy.cluster.ClusterNodeStatus;
import org.apache.iggy.consumergroup.ConsumerGroup;
import org.apache.iggy.consumergroup.ConsumerGroupDetails;
import org.apache.iggy.consumergroup.ConsumerGroupMember;
import org.apache.iggy.consumeroffset.ConsumerOffsetInfo;
import org.apache.iggy.message.HeaderKey;
import org.apache.iggy.message.HeaderValue;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.partition.Partition;
import org.apache.iggy.personalaccesstoken.PersonalAccessTokenInfo;
import org.apache.iggy.stream.StreamBase;
import org.apache.iggy.stream.StreamDetails;
import org.apache.iggy.system.ClientInfo;
import org.apache.iggy.system.ClientInfoDetails;
import org.apache.iggy.system.ConsumerGroupInfo;
import org.apache.iggy.system.OptionSpec;
import org.apache.iggy.system.Page;
import org.apache.iggy.system.PageCursor;
import org.apache.iggy.system.Snapshot;
import org.apache.iggy.system.Stats;
import org.apache.iggy.topic.Topic;
import org.apache.iggy.topic.TopicDetails;
import org.apache.iggy.user.GlobalPermissions;
import org.apache.iggy.user.UserInfo;
import org.apache.iggy.user.UserInfoDetails;
import org.apache.iggy.user.UserStatus;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.NullNode;
import tools.jackson.databind.node.ObjectNode;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * The canonical result forms of core/conformance/src/canonical.rs. The orchestrator decodes each result into its form
 * and refuses any field that the form does not have.
 */
final class Canonical {

    private Canonical() {}

    static ObjectNode object() {
        return JsonNodeFactory.instance.objectNode();
    }

    static ArrayNode array() {
        return JsonNodeFactory.instance.arrayNode();
    }

    static <T> ArrayNode list(List<T> values, Function<T, ObjectNode> form) {
        ArrayNode list = array();
        values.forEach(value -> list.add(form.apply(value)));
        return list;
    }

    /** The items of a page, and the cursor of the next page as its text, or null on the last page. */
    static <T> ObjectNode page(Page<T> page, Function<T, ObjectNode> form) {
        ObjectNode result = object();
        result.set("items", list(page.items(), form));
        result.put("next", page.next().map(PageCursor::toString).orElse(null));
        return result;
    }

    static ObjectNode stream(StreamBase stream) {
        return streamFields(
                stream.id(),
                stream.name(),
                stream.createdAt(),
                stream.size(),
                stream.messagesCount(),
                stream.topicsCount(),
                options(stream.options(), stream.derivedOptions()));
    }

    static ObjectNode streamDetails(StreamDetails stream) {
        ObjectNode details = streamFields(
                stream.id(),
                stream.name(),
                stream.createdAt(),
                stream.size(),
                stream.messagesCount(),
                stream.topicsCount(),
                options(stream.options(), stream.derivedOptions()));
        details.set("topics", list(stream.topics(), Canonical::topic));
        return details;
    }

    static ObjectNode topic(Topic topic) {
        return topicFields(
                topic.id(),
                topic.name(),
                topic.createdAt(),
                topic.size(),
                topic.messagesCount(),
                topic.partitionsCount(),
                options(topic.options(), topic.derivedOptions()));
    }

    static ObjectNode topicDetails(TopicDetails topic) {
        ObjectNode details = topicFields(
                topic.id(),
                topic.name(),
                topic.createdAt(),
                topic.size(),
                topic.messagesCount(),
                topic.partitionsCount(),
                options(topic.options(), topic.derivedOptions()));
        details.set("partitions", list(topic.partitions(), Canonical::partition));
        return details;
    }

    static ObjectNode partition(Partition partition) {
        ObjectNode result = object();
        result.put("id", partition.id());
        result.put("created_at", decimal(partition.createdAt()));
        result.put("segments_count", partition.segmentsCount());
        result.put("current_offset", decimal(partition.currentOffset()));
        result.put("size_bytes", decimal(new BigInteger(partition.size())));
        result.put("messages_count", decimal(partition.messagesCount()));
        return result;
    }

    static ObjectNode polled(PolledMessages polled) {
        ObjectNode result = object();
        result.put("partition_id", polled.partitionId());
        result.put("current_offset", decimal(polled.currentOffset()));
        result.put("count", polled.count());
        result.set("messages", list(polled.messages(), Canonical::message));
        return result;
    }

    static ObjectNode received(ReceivedMessage received) {
        ObjectNode result = object();
        result.put("partition_id", received.partitionId());
        result.set("message", message(received.message()));
        return result;
    }

    static ObjectNode consumerGroup(ConsumerGroupDetails group) {
        ObjectNode result = object();
        result.put("id", group.id());
        result.put("name", group.name());
        result.put("partitions_count", group.partitionsCount());
        result.put("members_count", group.membersCount());
        result.set("members", list(group.members(), Canonical::member));
        return result;
    }

    static ObjectNode consumerGroupSummary(ConsumerGroup group) {
        ObjectNode result = object();
        result.put("id", group.id());
        result.put("name", group.name());
        result.put("partitions_count", group.partitionsCount());
        result.put("members_count", group.membersCount());
        return result;
    }

    static ObjectNode consumerOffset(ConsumerOffsetInfo offset) {
        ObjectNode result = object();
        result.put("partition_id", offset.partitionId());
        result.put("current_offset", decimal(offset.currentOffset()));
        result.put("stored_offset", decimal(offset.storedOffset()));
        return result;
    }

    static ObjectNode user(UserInfo user) {
        return userFields(
                user.id(),
                user.username(),
                user.status(),
                user.createdAt(),
                options(user.options(), user.derivedOptions()));
    }

    static ObjectNode userDetails(UserInfoDetails user) {
        ObjectNode details = userFields(
                user.id(),
                user.username(),
                user.status(),
                user.createdAt(),
                options(user.options(), user.derivedOptions()));
        // Format 1 has global permissions only.
        details.set(
                "permissions",
                user.permissions()
                        .<JsonNode>map(granted -> object().set("global", globalPermissions(granted.global())))
                        .orElse(NullNode.getInstance()));
        return details;
    }

    static ObjectNode personalAccessToken(PersonalAccessTokenInfo token) {
        ObjectNode result = object();
        result.put("name", token.name());
        result.put("expiry_at", token.expiryAt().map(Canonical::decimal).orElse(null));
        return result;
    }

    static ObjectNode optionSpec(OptionSpec spec) {
        ObjectNode result = object();
        result.put("key", spec.key());
        result.put("kind", ValueText.kind(spec.defaultValue().kind()));
        result.put("updatable", spec.updatable());
        result.put("resettable", spec.resettable());
        result.put("secret", spec.secret());
        result.put("read_only", spec.readOnly());
        result.put("critical", spec.critical());
        return result;
    }

    static ObjectNode clientInfo(ClientInfo client) {
        return clientFields(
                client.clientId(),
                client.userId().orElse(null),
                client.address(),
                client.transport(),
                client.consumerGroupsCount());
    }

    static ObjectNode clientInfoDetails(ClientInfoDetails client) {
        ObjectNode details = clientFields(
                client.clientId(),
                client.userId().orElse(null),
                client.address(),
                client.transport(),
                client.consumerGroupsCount());
        ArrayNode groups = details.putArray("consumer_groups");
        for (ConsumerGroupInfo group : client.consumerGroups()) {
            ObjectNode entry = groups.addObject();
            entry.put("stream_id", group.streamId());
            entry.put("topic_id", group.topicId());
            entry.put("group_id", group.consumerGroupId());
        }
        return details;
    }

    static ObjectNode stats(Stats stats) {
        ObjectNode result = object();
        result.put("process_id", stats.processId());
        result.put("cpu_usage", stats.cpuUsage());
        result.put("total_cpu_usage", stats.totalCpuUsage());
        result.put("memory_usage", decimal(new BigInteger(stats.memoryUsage())));
        result.put("total_memory", decimal(new BigInteger(stats.totalMemory())));
        result.put("available_memory", decimal(new BigInteger(stats.availableMemory())));
        result.put("run_time", decimal(stats.runTime()));
        result.put("start_time", decimal(stats.startTime()));
        result.put("read_bytes", decimal(new BigInteger(stats.readBytes())));
        result.put("written_bytes", decimal(new BigInteger(stats.writtenBytes())));
        result.put("messages_size_bytes", decimal(new BigInteger(stats.messagesSizeBytes())));
        result.put("streams_count", stats.streamsCount());
        result.put("topics_count", stats.topicsCount());
        result.put("partitions_count", stats.partitionsCount());
        result.put("segments_count", stats.segmentsCount());
        result.put("messages_count", decimal(stats.messagesCount()));
        result.put("clients_count", stats.clientsCount());
        result.put("consumer_groups_count", stats.consumerGroupsCount());
        result.put("hostname", stats.hostname());
        result.put("os_name", stats.osName());
        result.put("os_version", stats.osVersion());
        result.put("kernel_version", stats.kernelVersion());
        result.put("iggy_server_version", stats.iggyServerVersion());
        result.put("iggy_server_semver", stats.iggyServerSemver().orElse(null));
        ArrayNode cacheMetrics = result.putArray("cache_metrics");
        stats.cacheMetrics().forEach((key, metrics) -> {
            ObjectNode entry = cacheMetrics.addObject();
            entry.put("stream_id", key.streamId());
            entry.put("topic_id", key.topicId());
            entry.put("partition_id", key.partitionId());
            entry.put("hits", decimal(metrics.hits()));
            entry.put("misses", decimal(metrics.misses()));
            entry.put("hit_ratio", metrics.hitRatio());
        });
        result.put("threads_count", stats.threadsCount());
        result.put("free_disk_space", decimal(new BigInteger(stats.freeDiskSpace())));
        result.put("total_disk_space", decimal(new BigInteger(stats.totalDiskSpace())));
        result.put("open_files_count", decimal(stats.openFilesCount()));
        result.put("open_files_limit", decimal(stats.openFilesLimit()));
        return result;
    }

    static ObjectNode snapshot(Snapshot snapshot) {
        return object().put("payload_hex", HexFormat.of().formatHex(snapshot.data()));
    }

    static ObjectNode clusterMetadata(ClusterMetadata metadata) {
        ObjectNode result = object();
        result.put("name", metadata.name());
        result.set("nodes", list(metadata.nodes(), Canonical::clusterNode));
        return result;
    }

    static String status(UserStatus status) {
        return status == UserStatus.Inactive ? "inactive" : "active";
    }

    static ObjectNode globalPermissions(GlobalPermissions global) {
        ObjectNode result = object();
        result.put("manage_servers", global.manageServers());
        result.put("read_servers", global.readServers());
        result.put("manage_users", global.manageUsers());
        result.put("read_users", global.readUsers());
        result.put("manage_streams", global.manageStreams());
        result.put("read_streams", global.readStreams());
        result.put("manage_topics", global.manageTopics());
        result.put("read_topics", global.readTopics());
        result.put("poll_messages", global.pollMessages());
        result.put("send_messages", global.sendMessages());
        return result;
    }

    /**
     * The keys that the client set and the keys that the server derived, in one map with the explicit flag of each.
     */
    static ObjectNode options(Map<String, HeaderValue> explicit, Map<String, HeaderValue> derived) {
        ObjectNode options = object();
        derived.forEach((key, value) -> options.set(key, option(value, false)));
        explicit.forEach((key, value) -> options.set(key, option(value, true)));
        return options;
    }

    /** A u64 as decimal text, because JavaScript and PHP round a JSON number above 2^53. Null stays null. */
    static String decimal(BigInteger value) {
        return value == null ? null : value.toString();
    }

    private static ObjectNode option(HeaderValue value, boolean explicit) {
        ObjectNode option = object();
        option.put("value", ValueText.text(value));
        option.put("kind", ValueText.kind(value.kind()));
        option.put("explicit", explicit);
        return option;
    }

    private static ObjectNode streamFields(
            long id,
            String name,
            BigInteger createdAt,
            String size,
            BigInteger messagesCount,
            long topicsCount,
            ObjectNode options) {
        ObjectNode stream = object();
        stream.put("id", id);
        stream.put("name", name);
        stream.put("created_at", decimal(createdAt));
        stream.put("size_bytes", decimal(new BigInteger(size)));
        stream.put("messages_count", decimal(messagesCount));
        stream.put("topics_count", topicsCount);
        stream.set("options", options);
        return stream;
    }

    private static ObjectNode topicFields(
            long id,
            String name,
            BigInteger createdAt,
            String size,
            BigInteger messagesCount,
            long partitionsCount,
            ObjectNode options) {
        ObjectNode topic = object();
        topic.put("id", id);
        topic.put("name", name);
        topic.put("created_at", decimal(createdAt));
        topic.put("size_bytes", decimal(new BigInteger(size)));
        topic.put("messages_count", decimal(messagesCount));
        topic.put("partitions_count", partitionsCount);
        topic.set("options", options);
        return topic;
    }

    private static ObjectNode userFields(
            long id, String username, UserStatus status, BigInteger createdAt, ObjectNode options) {
        ObjectNode user = object();
        user.put("id", id);
        user.put("username", username);
        user.put("status", status(status));
        user.put("created_at", decimal(createdAt));
        user.set("options", options);
        return user;
    }

    /** A null user id stays null: the client has not signed in. */
    private static ObjectNode clientFields(
            long clientId, Long userId, String address, String transport, long consumerGroupsCount) {
        ObjectNode client = object();
        client.put("client_id", clientId);
        client.put("user_id", userId);
        client.put("address", address);
        client.put("transport", transportName(transport));
        client.put("consumer_groups_count", consumerGroupsCount);
        return client;
    }

    /**
     * The corpus name of a transport, such as {@code TCP} for the {@code Tcp} of the SDK. Other names pass through.
     */
    private static String transportName(String transport) {
        return switch (transport) {
            case "Tcp" -> "TCP";
            case "Quic" -> "QUIC";
            case "Ipc" -> "IPC";
            default -> transport;
        };
    }

    private static ObjectNode message(Message message) {
        ObjectNode result = object();
        result.put("offset", decimal(message.header().offset()));
        result.put("id", message.header().id().toBigInteger().toString());
        result.put("timestamp", decimal(message.header().timestamp()));
        result.put("origin_timestamp", decimal(message.header().originTimestamp()));
        result.put("checksum", decimal(message.header().checksum()));
        String text = utf8(message.payload());
        if (text != null) {
            result.put("payload", text);
        }
        result.put("payload_hex", HexFormat.of().formatHex(message.payload()));
        // A key has a kind of its own, so a raw key and a string key with the same bytes are two headers.
        ArrayNode headers = result.putArray("headers");
        for (Map.Entry<HeaderKey, HeaderValue> header : message.userHeaders().entrySet()) {
            ObjectNode entry = headers.addObject();
            ObjectNode key = entry.putObject("key");
            key.put("kind", ValueText.kind(header.getKey().kind()));
            key.put("value", ValueText.text(header.getKey()));
            ObjectNode value = entry.putObject("value");
            value.put("kind", ValueText.kind(header.getValue().kind()));
            value.put("value", ValueText.text(header.getValue()));
        }
        return result;
    }

    private static ObjectNode member(ConsumerGroupMember member) {
        ObjectNode result = object();
        result.put("id", member.id());
        result.put("partitions_count", member.partitionsCount());
        ArrayNode partitions = result.putArray("partitions");
        if (member.partitions() != null) {
            member.partitions().forEach(partitions::add);
        }
        return result;
    }

    private static ObjectNode clusterNode(ClusterNode node) {
        ObjectNode result = object();
        result.put("replica_id", node.replicaId());
        result.put("name", node.name());
        result.put("ip", node.ip());
        ObjectNode endpoints = result.putObject("endpoints");
        endpoints.put("tcp", node.endpoints().tcp());
        endpoints.put("quic", node.endpoints().quic());
        endpoints.put("http", node.endpoints().http());
        endpoints.put("websocket", node.endpoints().websocket());
        result.put("role", role(node.role()));
        result.put("status", nodeStatus(node.status()));
        return result;
    }

    private static String role(ClusterNodeRole role) {
        return switch (role) {
            case Leader -> "leader";
            case Follower -> "follower";
        };
    }

    private static String nodeStatus(ClusterNodeStatus status) {
        return switch (status) {
            case Healthy -> "healthy";
            case Starting -> "starting";
            case Stopping -> "stopping";
            case Unreachable -> "unreachable";
            case Maintenance -> "maintenance";
            case Unknown -> "unknown";
        };
    }

    /** The payload as text, or null when it is not valid UTF-8. */
    private static String utf8(byte[] payload) {
        try {
            return StandardCharsets.UTF_8
                    .newDecoder()
                    .decode(ByteBuffer.wrap(payload))
                    .toString();
        } catch (CharacterCodingException notText) {
            return null;
        }
    }
}
