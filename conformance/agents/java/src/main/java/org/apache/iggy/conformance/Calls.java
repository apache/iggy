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

import org.apache.iggy.client.async.reader.IggyConsumer;
import org.apache.iggy.client.async.reader.PartitionReader;
import org.apache.iggy.client.async.reader.PartitionReaderBuilder;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClient;
import org.apache.iggy.conformance.Entities.Guarded;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.identifier.ConsumerId;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.identifier.UserId;
import org.apache.iggy.message.Checkpoint;
import org.apache.iggy.message.PollOptions;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.stream.StreamOptions;
import org.apache.iggy.stream.StreamUpdate;
import org.apache.iggy.system.MetadataChangesQuery;
import org.apache.iggy.system.OptionsScope;
import org.apache.iggy.system.SnapshotCompression;
import org.apache.iggy.system.SystemSnapshotType;
import org.apache.iggy.topic.TopicOptions;
import org.apache.iggy.topic.TopicUpdate;
import org.apache.iggy.user.UserUpdate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

/** The methods of conformance/README.md: read the arguments, call the SDK, return the canonical form of the result. */
final class Calls {

    /** The budget of a resolution that names none. The Java SDK has no default, so this is that of Rust and Go. */
    private static final Duration DEFAULT_RESOLVE_DEADLINE = Duration.ofSeconds(30);

    /** The partitions of a topic that names none. The Java SDK has no default, so this is that of Rust. */
    private static final long DEFAULT_PARTITIONS_COUNT = 1;

    private final Entities entities;

    Calls(Entities entities) {
        this.entities = entities;
    }

    /** The result of a call, or null for a method without one. */
    JsonNode call(Call call, String entity, String method, JsonNode raw, String saveAs) {
        if (method.equals("next")) {
            Args.of(raw);
            return next(call, entity);
        }
        AsyncIggyTcpClient client = entities.client(entity);
        if (client == null) {
            throw new IllegalArgumentException("no client " + entity);
        }
        return switch (method) {
            case "connect" -> noArgsCall(raw, () -> call.await(client::connect));
            case "disconnect" -> noArgsCall(raw, () -> call.await(client::disconnect));
            case "ping" ->
                noArgsCall(raw, () -> call.await(() -> client.system().ping()));
            case "logout_user" ->
                noArgsCall(raw, () -> call.await(() -> client.users().logout()));
            case "login_user" -> {
                Args args = Args.of(raw, "username", "password");
                var identity = call.await(() -> client.users().login(args.text("username"), args.text("password")));
                yield Canonical.object().put("user_id", identity.userId());
            }
            case "get_stream" -> {
                Args args = Args.of(raw, "stream_id");
                yield call.await(() -> client.streams().getStream(streamId(args)))
                        .<JsonNode>map(Canonical::streamDetails)
                        .orElse(null);
            }
            case "get_streams" -> {
                Args.of(raw);
                yield Canonical.list(call.await(() -> client.streams().getStreams()), Canonical::stream);
            }
            case "get_streams_page" -> {
                Args args = Args.of(raw, "order", "descending", "limit", "cursor", "name");
                yield Canonical.page(
                        call.await(() -> client.streams().getStreamsPage(args.namedPage())), Canonical::stream);
            }
            case "create_stream" -> createStream(call, client, Args.of(raw, "name", "encryption_key_hex"));
            case "update_stream" -> updateStream(call, client, Args.of(raw, "stream_id", "name", "reset"));
            case "delete_stream" -> {
                Args args = Args.of(raw, "stream_id");
                call.await(() -> client.streams().deleteStream(streamId(args)));
                yield null;
            }
            case "get_topic" -> {
                Args args = Args.of(raw, "stream_id", "topic_id");
                yield call.await(() -> client.topics().getTopic(streamId(args), topicId(args)))
                        .<JsonNode>map(Canonical::topicDetails)
                        .orElse(null);
            }
            case "get_topics" -> {
                Args args = Args.of(raw, "stream_id");
                yield Canonical.list(call.await(() -> client.topics().getTopics(streamId(args))), Canonical::topic);
            }
            case "get_topics_page" -> {
                Args args = Args.of(raw, "stream_id", "order", "descending", "limit", "cursor", "name");
                yield Canonical.page(
                        call.await(() -> client.topics().getTopicsPage(streamId(args), args.namedPage())),
                        Canonical::topic);
            }
            case "create_topic" ->
                createTopic(
                        call,
                        client,
                        Args.of(raw, "stream_id", "name", "partitions_count", "message_expiry", "max_topic_size"));
            case "update_topic" ->
                updateTopic(
                        call,
                        client,
                        Args.of(raw, "stream_id", "topic_id", "name", "message_expiry", "max_topic_size", "reset"));
            case "delete_topic" -> {
                Args args = Args.of(raw, "stream_id", "topic_id");
                call.await(() -> client.topics().deleteTopic(streamId(args), topicId(args)));
                yield null;
            }
            case "create_partitions" -> {
                Args args = Args.of(raw, "stream_id", "topic_id", "partitions_count");
                call.await(() -> client.partitions()
                        .createPartitions(streamId(args), topicId(args), args.u32("partitions_count")));
                yield null;
            }
            case "delete_partitions" -> {
                Args args = Args.of(raw, "stream_id", "topic_id", "partitions_count");
                call.await(() -> client.partitions()
                        .deletePartitions(streamId(args), topicId(args), args.u32("partitions_count")));
                yield null;
            }
            case "delete_segments" -> {
                Args args = Args.of(raw, "stream_id", "topic_id", "partition_id", "segments_count");
                call.await(() -> client.partitions()
                        .deleteSegments(
                                streamId(args), topicId(args), args.u32("partition_id"), args.u32("segments_count")));
                yield null;
            }
            case "get_partitions_page" -> {
                Args args = Args.of(raw, "stream_id", "topic_id", "order", "descending", "limit", "cursor");
                yield Canonical.page(
                        call.await(() ->
                                client.partitions().getPartitionsPage(streamId(args), topicId(args), args.page())),
                        Canonical::partition);
            }
            case "send_messages" -> {
                Args args = Args.of(raw, "stream_id", "topic_id", "partitioning", "messages");
                call.await(() -> client.messages()
                        .sendMessages(
                                streamId(args),
                                topicId(args),
                                args.partitioning("partitioning"),
                                args.messages("messages")));
                yield null;
            }
            case "poll_messages" ->
                pollMessages(
                        call,
                        entity,
                        client,
                        Args.of(
                                raw,
                                "stream_id",
                                "topic_id",
                                "partition_id",
                                "consumer",
                                "strategy",
                                "count",
                                "commit",
                                "max_wait_ms",
                                "min_count"));
            case "create_consumer_group" -> {
                Args args = Args.of(raw, "stream_id", "topic_id", "name");
                yield Canonical.consumerGroup(call.await(() ->
                        client.consumerGroups().createConsumerGroup(streamId(args), topicId(args), args.text("name"))));
            }
            case "get_consumer_group" -> {
                Args args = Args.of(raw, "stream_id", "topic_id", "group_id");
                yield call.await(() ->
                                client.consumerGroups().getConsumerGroup(streamId(args), topicId(args), groupId(args)))
                        .<JsonNode>map(Canonical::consumerGroup)
                        .orElse(null);
            }
            case "delete_consumer_group" -> {
                Args args = Args.of(raw, "stream_id", "topic_id", "group_id");
                call.await(() ->
                        client.consumerGroups().deleteConsumerGroup(streamId(args), topicId(args), groupId(args)));
                yield null;
            }
            case "get_consumer_groups" -> {
                Args args = Args.of(raw, "stream_id", "topic_id");
                yield Canonical.list(
                        call.await(() -> client.consumerGroups().getConsumerGroups(streamId(args), topicId(args))),
                        Canonical::consumerGroupSummary);
            }
            case "get_consumer_groups_page" -> {
                Args args = Args.of(raw, "stream_id", "topic_id", "order", "descending", "limit", "cursor", "name");
                yield Canonical.page(
                        call.await(() -> client.consumerGroups()
                                .getConsumerGroupsPage(streamId(args), topicId(args), args.namedPage())),
                        Canonical::consumerGroupSummary);
            }
            case "join_consumer_group" -> {
                Args args = Args.of(raw, "stream_id", "topic_id", "group_id");
                call.await(
                        () -> client.consumerGroups().joinConsumerGroup(streamId(args), topicId(args), groupId(args)));
                yield null;
            }
            case "leave_consumer_group" -> {
                Args args = Args.of(raw, "stream_id", "topic_id", "group_id");
                call.await(
                        () -> client.consumerGroups().leaveConsumerGroup(streamId(args), topicId(args), groupId(args)));
                yield null;
            }
            case "store_consumer_offset" -> {
                Args args = Args.of(raw, "consumer", "stream_id", "topic_id", "partition_id", "offset");
                call.await(() -> client.consumerOffsets()
                        .storeConsumerOffset(
                                streamId(args),
                                topicId(args),
                                Optional.of(args.u32("partition_id")),
                                args.consumer("consumer"),
                                Args.u64(args.required("offset"), "offset")));
                yield null;
            }
            case "get_consumer_offset" -> {
                Args args = Args.of(raw, "consumer", "stream_id", "topic_id", "partition_id");
                yield call.await(() -> client.consumerOffsets()
                                .getConsumerOffset(
                                        streamId(args),
                                        topicId(args),
                                        Optional.of(args.u32("partition_id")),
                                        args.consumer("consumer")))
                        .<JsonNode>map(Canonical::consumerOffset)
                        .orElse(null);
            }
            case "delete_consumer_offset" -> {
                Args args = Args.of(raw, "consumer", "stream_id", "topic_id", "partition_id");
                call.await(() -> client.consumerOffsets()
                        .deleteConsumerOffset(
                                streamId(args),
                                topicId(args),
                                Optional.of(args.u32("partition_id")),
                                args.consumer("consumer")));
                yield null;
            }
            case "store_consumer_position" -> {
                Args args = Args.of(raw, "consumer", "stream_id", "topic_id", "checkpoint");
                Checkpoint checkpoint = checkpoint(entity, args);
                call.await(() -> client.consumerOffsets()
                        .storeConsumerPosition(streamId(args), topicId(args), args.consumer("consumer"), checkpoint));
                yield null;
            }
            case "delete_consumer_position" -> {
                Args args = Args.of(raw, "consumer", "stream_id", "topic_id", "checkpoint");
                Checkpoint checkpoint = checkpoint(entity, args);
                call.await(() -> client.consumerOffsets()
                        .deleteConsumerPosition(streamId(args), topicId(args), args.consumer("consumer"), checkpoint));
                yield null;
            }
            case "build_reader" ->
                buildReader(
                        call,
                        client,
                        Args.of(
                                raw,
                                "stream_id",
                                "topic_id",
                                "consumer",
                                "partitions",
                                "start",
                                "max_wait_ms",
                                "commit"),
                        saveAs);
            case "build_consumer" ->
                buildConsumer(
                        call,
                        client,
                        Args.of(raw, "stream_id", "topic_id", "group", "max_wait_ms", "count", "commit"),
                        saveAs);
            case "resolve_operation" -> {
                Args args = Args.of(raw, "operation_id", "deadline_ms");
                Duration budget = args.milliseconds("deadline_ms").orElse(DEFAULT_RESOLVE_DEADLINE);
                call.await(() -> client.resolveOperation(args.u64("operation_id"), budget));
                yield null;
            }
            case "abandon_operation" -> {
                Args args = Args.of(raw, "operation_id");
                call.await(() -> client.abandonOperation(args.u64("operation_id")));
                yield null;
            }
            case "send_binary_request" -> {
                Args args = Args.of(raw, "code", "payload_hex");
                yield rawReply(
                        call.await(() -> client.sendBinaryRequest((int) args.u32("code"), args.hex("payload_hex"))));
            }
            case "send_binary_request_to_replica" -> {
                Args args = Args.of(raw, "code", "payload_hex", "replica");
                yield rawReply(call.await(() -> client.sendBinaryRequestToReplica(
                        (int) args.u32("code"), args.hex("payload_hex"), (int) args.u32("replica"))));
            }
            case "describe_options" -> {
                Args args = Args.of(raw, "scope");
                yield Canonical.list(
                        call.await(() -> client.system().describeOptions(scope(args.text("scope")))),
                        Canonical::optionSpec);
            }
            case "get_me" -> {
                Args.of(raw);
                yield Canonical.clientInfoDetails(
                        call.await(() -> client.system().getMe()));
            }
            case "get_client" -> {
                Args args = Args.of(raw, "client_id");
                yield call.await(() -> client.system().getClient(args.u32("client_id")))
                        .<JsonNode>map(Canonical::clientInfoDetails)
                        .orElse(null);
            }
            case "get_clients" -> {
                Args.of(raw);
                yield Canonical.list(call.await(() -> client.system().getClients()), Canonical::clientInfo);
            }
            case "get_stats" -> {
                Args.of(raw);
                yield Canonical.stats(call.await(() -> client.system().getStats()));
            }
            case "snapshot" -> {
                Args args = Args.of(raw, "compression", "snapshot_types");
                List<SystemSnapshotType> types = args.texts("snapshot_types").stream()
                        .map(Calls::snapshotType)
                        .toList();
                yield Canonical.snapshot(
                        call.await(() -> client.system().snapshot(compression(args.text("compression")), types)));
            }
            case "create_user" -> {
                Args args = Args.of(raw, "username", "password", "status", "permissions");
                yield Canonical.userDetails(call.await(() -> client.users()
                        .createUser(
                                args.text("username"),
                                args.text("password"),
                                args.status("status"),
                                args.permissions("permissions"))));
            }
            case "get_user" -> {
                Args args = Args.of(raw, "user_id");
                yield call.await(() -> client.users().getUser(userId(args)))
                        .<JsonNode>map(Canonical::userDetails)
                        .orElse(null);
            }
            case "update_user" -> {
                Args args = Args.of(raw, "user_id", "username", "status");
                UserUpdate.Builder update = UserUpdate.builder();
                args.optionalText("username").ifPresent(update::username);
                if (args.has("status")) {
                    update.status(args.status("status"));
                }
                call.await(() -> client.users().updateUser(userId(args), update.build()));
                yield null;
            }
            case "delete_user" -> {
                Args args = Args.of(raw, "user_id");
                call.await(() -> client.users().deleteUser(userId(args)));
                yield null;
            }
            case "get_users" -> {
                Args.of(raw);
                yield Canonical.list(call.await(() -> client.users().getUsers()), Canonical::user);
            }
            case "get_users_page" -> {
                Args args = Args.of(raw, "order", "descending", "limit", "cursor", "name");
                yield Canonical.page(call.await(() -> client.users().getUsersPage(args.namedPage())), Canonical::user);
            }
            case "update_permissions" -> {
                Args args = Args.of(raw, "user_id", "permissions");
                call.await(() -> client.users().updatePermissions(userId(args), args.permissions("permissions")));
                yield null;
            }
            case "change_password" -> {
                Args args = Args.of(raw, "user_id", "current_password", "new_password");
                call.await(() -> client.users()
                        .changePassword(userId(args), args.text("current_password"), args.text("new_password")));
                yield null;
            }
            case "get_personal_access_tokens" -> {
                Args.of(raw);
                yield Canonical.list(
                        call.await(() -> client.personalAccessTokens().getPersonalAccessTokens()),
                        Canonical::personalAccessToken);
            }
            case "create_personal_access_token" -> {
                Args args = Args.of(raw, "name", "expiry");
                var token = call.await(() -> client.personalAccessTokens()
                        .createPersonalAccessToken(
                                args.text("name"), args.expiry("expiry").orElseThrow()));
                yield Canonical.object().put("token", token.token());
            }
            case "delete_personal_access_token" -> {
                Args args = Args.of(raw, "name");
                call.await(() -> client.personalAccessTokens().deletePersonalAccessToken(args.text("name")));
                yield null;
            }
            case "login_with_personal_access_token" -> {
                Args args = Args.of(raw, "token");
                var identity = call.await(
                        () -> client.personalAccessTokens().loginWithPersonalAccessToken(args.text("token")));
                yield Canonical.object().put("user_id", identity.userId());
            }
            case "get_metadata_changes" -> {
                Args args = Args.of(raw, "start", "groups", "limit");
                MetadataChangesQuery.Builder query = MetadataChangesQuery.builder()
                        .start(args.metadataStart("start"))
                        .groups(args.metadataGroups("groups"));
                args.optionalU32("limit").ifPresent(query::limit);
                yield MetadataView.changes(call.await(() -> client.system().getMetadataChanges(query.build())));
            }
            case "get_connection_info" -> {
                Args.of(raw);
                yield Canonical.object()
                        .put("server_address", client.getConnectionInfo().serverAddress());
            }
            case "get_cluster_identity",
                    "get_cluster_members_page",
                    "get_cluster_operation",
                    "admit_cluster_node",
                    "cancel_cluster_operation",
                    "move_cluster_partition",
                    "evacuate_cluster_node",
                    "redistribute_cluster_nodes",
                    "replace_cluster_node",
                    "maintain_cluster_node",
                    "promote_metadata_voters",
                    "remove_metadata_voter",
                    "activate_release" -> ClusterCalls.run(call, client.system(), method, raw);
            case "get_cluster_metadata" -> {
                Args.of(raw);
                yield Canonical.clusterMetadata(call.await(() -> client.system().getClusterMetadata()));
            }
            case "retire_geo_origin" -> {
                Args args = Args.of(raw, "origin");
                call.await(() -> client.system().retireGeoOrigin(args.text("origin")));
                yield null;
            }
            default -> throw new Reply.NotSupported("the method " + method);
        };
    }

    private JsonNode next(Call call, String entity) {
        Guarded<PartitionReader> reader = entities.reader(entity);
        if (reader != null) {
            return Canonical.polled(locked(call, reader, PartitionReader::next));
        }
        Guarded<IggyConsumer> consumer = entities.consumer(entity);
        if (consumer != null) {
            return Canonical.received(locked(call, consumer, IggyConsumer::next));
        }
        throw new IllegalArgumentException("no reader or consumer " + entity);
    }

    private static JsonNode createStream(Call call, AsyncIggyTcpClient client, Args args) {
        StreamOptions options = args.has("encryption_key_hex")
                ? StreamOptions.builder()
                        .encryptionKey(args.hex("encryption_key_hex"))
                        .build()
                : StreamOptions.empty();
        return Canonical.streamDetails(call.await(() -> client.streams().createStream(args.text("name"), options)));
    }

    private static JsonNode updateStream(Call call, AsyncIggyTcpClient client, Args args) {
        StreamUpdate.Builder update = StreamUpdate.builder();
        args.optionalText("name").ifPresent(update::name);
        args.texts("reset").forEach(update::rawReset);
        call.await(() -> client.streams().updateStream(streamId(args), update.build()));
        return null;
    }

    private static JsonNode createTopic(Call call, AsyncIggyTcpClient client, Args args) {
        long partitionsCount = args.optionalU32("partitions_count").orElse(DEFAULT_PARTITIONS_COUNT);
        TopicOptions.Builder options = TopicOptions.builder();
        args.expiry("message_expiry").ifPresent(options::messageExpiry);
        args.topicSize("max_topic_size").ifPresent(options::maxTopicSize);
        return Canonical.topicDetails(call.await(() ->
                client.topics().createTopic(streamId(args), args.text("name"), partitionsCount, options.build())));
    }

    private static JsonNode updateTopic(Call call, AsyncIggyTcpClient client, Args args) {
        TopicUpdate.Builder update = TopicUpdate.builder();
        args.optionalText("name").ifPresent(update::name);
        args.expiry("message_expiry").ifPresent(update::messageExpiry);
        args.topicSize("max_topic_size").ifPresent(update::maxTopicSize);
        args.texts("reset").forEach(update::rawReset);
        call.await(() -> client.topics().updateTopic(streamId(args), topicId(args), update.build()));
        return null;
    }

    private JsonNode pollMessages(Call call, String entity, AsyncIggyTcpClient client, Args args) {
        PollOptions options = pollOptions(args);
        PolledMessages polled = call.await(() -> client.messages()
                .pollMessages(
                        streamId(args),
                        topicId(args),
                        args.u32("partition_id"),
                        args.consumer("consumer"),
                        args.strategy("strategy"),
                        options));
        entities.keepPoll(call, entity, polled);
        return Canonical.polled(polled);
    }

    /**
     * The checkpoint of a message of the last poll of the client, which only the SDK can build. Without such a message
     * the test is at fault, not the SDK.
     */
    private Checkpoint checkpoint(String entity, Args args) {
        long message = Args.of(args.required("checkpoint"), "message").u32("message");
        PolledMessages polled = entities.poll(entity);
        if (polled == null || message >= polled.messages().size()) {
            throw new IllegalArgumentException("the last poll of " + entity + " has no message " + message);
        }
        return polled.checkpointAt((int) message).orElseThrow();
    }

    private JsonNode buildReader(Call call, AsyncIggyTcpClient client, Args args, String saveAs) {
        String entity = requireSaveAs("build_reader", saveAs);
        PartitionReaderBuilder builder = client.reader(streamId(args), topicId(args), args.consumer("consumer"));
        args.partitionIds("partitions").ifPresent(builder::partitions);
        if (args.has("start")) {
            builder.start(args.strategy("start"));
        }
        builder.options(readerOptions(args));
        entities.keepReader(call, entity, call.awaitBuild(builder::build));
        return null;
    }

    private JsonNode buildConsumer(Call call, AsyncIggyTcpClient client, Args args, String saveAs) {
        String entity = requireSaveAs("build_consumer", saveAs);
        PollOptions options = readerOptions(args);
        options = args.optionalU32("count").map(options::withCount).orElse(options);
        Consumer group = Consumer.group(ConsumerId.of(args.text("group")));
        PartitionReaderBuilder builder =
                client.reader(streamId(args), topicId(args), group).options(options);
        entities.keepConsumer(call, entity, call.awaitBuild(() -> IggyConsumer.build(builder)));
        return null;
    }

    private static PollOptions pollOptions(Args args) {
        PollOptions options =
                PollOptions.defaults().withCount(args.u32("count")).withCommit(args.commit("commit"));
        options = args.milliseconds("max_wait_ms").map(options::withMaxWait).orElse(options);
        return args.optionalU32("min_count").map(options::withMinCount).orElse(options);
    }

    /** The options of a reader. Without {@code max_wait_ms} it does not wait, as the README says. */
    private static PollOptions readerOptions(Args args) {
        Duration maxWait = args.milliseconds("max_wait_ms").orElse(Duration.ZERO);
        return PollOptions.waitFor(maxWait).withCommit(args.commit("commit"));
    }

    private static JsonNode noArgsCall(JsonNode raw, Runnable call) {
        Args.of(raw);
        call.run();
        return null;
    }

    /** Takes the next batch or message, one call at a time. A call that was cancelled while it waited reads nothing. */
    private static <E, T> T locked(Call call, Guarded<E> guarded, Function<E, CompletableFuture<T>> next) {
        guarded.lock().lock();
        try {
            return call.await(() -> next.apply(guarded.value()));
        } finally {
            guarded.lock().unlock();
        }
    }

    private static ObjectNode rawReply(byte[] payload) {
        return Canonical.object().put("payload_hex", HexFormat.of().formatHex(payload));
    }

    private static String requireSaveAs(String method, String saveAs) {
        if (saveAs == null || saveAs.isEmpty()) {
            throw new IllegalArgumentException(method + " needs save_as");
        }
        return saveAs;
    }

    private static OptionsScope scope(String scope) {
        return switch (scope) {
            case "stream" -> OptionsScope.Stream;
            case "topic" -> OptionsScope.Topic;
            case "user" -> OptionsScope.User;
            default -> throw new IllegalArgumentException("unknown options scope " + scope);
        };
    }

    private static SnapshotCompression compression(String compression) {
        return switch (compression) {
            case "stored" -> SnapshotCompression.Stored;
            case "deflated" -> SnapshotCompression.Deflated;
            case "bzip2" -> SnapshotCompression.Bzip2;
            case "zstd" -> SnapshotCompression.Zstd;
            case "lzma" -> SnapshotCompression.Lzma;
            case "xz" -> SnapshotCompression.Xz;
            default -> throw new IllegalArgumentException("unknown snapshot compression " + compression);
        };
    }

    private static SystemSnapshotType snapshotType(String type) {
        return switch (type) {
            case "filesystem_overview" -> SystemSnapshotType.FilesystemOverview;
            case "process_list" -> SystemSnapshotType.ProcessList;
            case "resource_usage" -> SystemSnapshotType.ResourceUsage;
            case "test" -> SystemSnapshotType.Test;
            case "server_logs" -> SystemSnapshotType.ServerLogs;
            case "server_config" -> SystemSnapshotType.ServerConfig;
            case "all" -> SystemSnapshotType.All;
            default -> throw new IllegalArgumentException("unknown snapshot type " + type);
        };
    }

    private static StreamId streamId(Args args) {
        return args.id("stream_id", StreamId::of, StreamId::of);
    }

    private static TopicId topicId(Args args) {
        return args.id("topic_id", TopicId::of, TopicId::of);
    }

    private static ConsumerId groupId(Args args) {
        return args.id("group_id", ConsumerId::of, ConsumerId::of);
    }

    private static UserId userId(Args args) {
        return args.id("user_id", UserId::of, UserId::of);
    }
}
