// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

// The methods of a client: decode the arguments, call the SDK, and return the canonical form of the result.

using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Iggy.Consumers;
using Apache.Iggy.Contracts;
using Apache.Iggy.Contracts.Auth;
using Apache.Iggy.Extensions;
using Apache.Iggy.Headers;
using Apache.Iggy.IggyClient;
using Apache.Iggy.Kinds;
using Apache.Iggy.Messages;
using Microsoft.Extensions.Logging.Abstractions;

namespace Apache.Iggy.ConformanceAgent;

internal static class Calls
{
    // The SDK has no default consumer. Consumer 0 is the default of the Rust and Go SDKs.
    private static readonly Consumer DefaultConsumer = Consumer.New(0);

    // ResolveOperationAsync takes no default budget. This is the request timeout of the SDK, and the default of the
    // Rust and Go SDKs.
    private static readonly TimeSpan DefaultResolveDeadline = TimeSpan.FromSeconds(30);

    // CreateTopicAsync takes no default count. This is DEFAULT_PARTITIONS_COUNT of the Rust SDK.
    private const uint DefaultPartitionsCount = 1;

    /// <summary>Calls a method of a client. A poll adds its batch to <paramref name="polls" />.</summary>
    internal static Task<Reply> CallAsync(Agent agent, ClientEntity entity, string method, JsonElement args,
        string? saveAs, Polls polls, CancellationToken token)
    {
        var client = entity.Client;
        return method switch
        {
            "connect" => Run<NoArgs>(args, _ => client.ConnectAsync(token)),
            "disconnect" => Run<NoArgs>(args, _ => client.DisconnectAsync()),
            "ping" => Run<NoArgs>(args, _ => client.PingAsync(token)),
            "login_user" => Run<LoginUserArgs, AuthResponse?>(args,
                login => client.LoginUserAsync(login.Username, login.Password, token),
                identity => identity is null ? null : new IdentityResult(identity.UserId)),
            "login_with_personal_access_token" => Run<LoginWithPersonalAccessTokenArgs, AuthResponse?>(args,
                login => client.LoginWithPersonalAccessTokenAsync(login.Token, token),
                identity => identity is null ? null : new IdentityResult(identity.UserId)),
            "logout_user" => Run<NoArgs>(args, _ => client.LogoutUserAsync(token)),
            "get_stream" => Run<StreamArgs, StreamResponse?>(args,
                stream => client.GetStreamByIdAsync(stream.StreamId, token),
                stream => stream is null ? null : StreamDetailsResult.From(stream)),
            "get_streams" => Run<NoArgs, IReadOnlyList<StreamResponse>>(args, _ => client.GetStreamsAsync(token),
                streams => streams.Select(StreamResult.From).ToList()),
            "get_streams_page" => Run<NamedPageArgs, Page<StreamResponse>>(args,
                page => client.GetStreamsPageAsync(page.Query, token), page => Canonical.Page(page, StreamResult.From)),
            "create_stream" => Run<CreateStreamArgs, StreamResponse?>(args, create => client.CreateStreamAsync(
                    create.Name, create.EncryptionKeyHex is { } key
                        ? new StreamOptions { EncryptionKey = Convert.FromHexString(key) }
                        : null, token),
                stream => stream is null ? null : StreamDetailsResult.From(stream)),
            "update_stream" => Run<UpdateStreamArgs>(args, update => client.UpdateStreamAsync(update.StreamId,
                new StreamUpdate { Name = update.Name, RawReset = RawReset(update.Reset) }, token)),
            "delete_stream" => Run<StreamArgs>(args, stream => client.DeleteStreamAsync(stream.StreamId, token)),
            "get_topic" => Run<TopicArgs, TopicResponse?>(args,
                topic => client.GetTopicByIdAsync(topic.StreamId, topic.TopicId, token),
                topic => topic is null ? null : TopicDetailsResult.From(topic)),
            "get_topics" => Run<StreamArgs, IReadOnlyList<TopicResponse>>(args,
                stream => client.GetTopicsAsync(stream.StreamId, token),
                topics => topics.Select(TopicResult.From).ToList()),
            "get_topics_page" => Run<TopicsPageArgs, Page<TopicResponse>>(args,
                page => client.GetTopicsPageAsync(page.StreamId, page.Query, token),
                page => Canonical.Page(page, TopicResult.From)),
            "create_topic" => CreateTopicAsync(client, args, token),
            "update_topic" => Run<UpdateTopicArgs>(args, update => client.UpdateTopicAsync(update.StreamId,
                update.TopicId, new TopicUpdate
                {
                    Name = update.Name,
                    MessageExpiry = update.MessageExpiry?.Value,
                    MaxTopicSize = update.MaxTopicSize?.Value,
                    RawReset = RawReset(update.Reset)
                }, token)),
            "delete_topic" => Run<TopicArgs>(args,
                topic => client.DeleteTopicAsync(topic.StreamId, topic.TopicId, token)),
            "create_partitions" => Run<PartitionsArgs>(args, partitions => client.CreatePartitionsAsync(
                partitions.StreamId, partitions.TopicId, partitions.PartitionsCount, token)),
            "delete_partitions" => Run<PartitionsArgs>(args, partitions => client.DeletePartitionsAsync(
                partitions.StreamId, partitions.TopicId, partitions.PartitionsCount, token)),
            "get_partitions_page" => Run<PartitionsPageArgs, Page<PartitionResponse>>(args,
                page => client.GetPartitionsPageAsync(page.StreamId, page.TopicId, page.Query, token),
                page => Canonical.Page(page, PartitionResult.From)),
            "delete_segments" => Run<DeleteSegmentsArgs>(args, segments => client.DeleteSegmentsAsync(
                segments.StreamId, segments.TopicId, segments.PartitionId, segments.SegmentsCount, token)),
            "send_messages" => Run<SendMessagesArgs>(args, send => client.SendMessagesAsync(send.StreamId,
                send.TopicId, send.Partitioning, send.Messages.Select(BuildMessage).ToList(), token)),
            "poll_messages" => PollMessagesAsync(entity, args, polls, token),
            "create_consumer_group" => Run<CreateConsumerGroupArgs, ConsumerGroupResponse?>(args,
                create => client.CreateConsumerGroupAsync(create.StreamId, create.TopicId, create.Name, token),
                group => group is null ? null : ConsumerGroupResult.From(group)),
            "get_consumer_group" => Run<ConsumerGroupArgs, ConsumerGroupResponse?>(args,
                group => client.GetConsumerGroupByIdAsync(group.StreamId, group.TopicId, group.GroupId, token),
                group => group is null ? null : ConsumerGroupResult.From(group)),
            "get_consumer_groups" => Run<TopicArgs, IReadOnlyList<ConsumerGroupResponse>>(args,
                topic => client.GetConsumerGroupsAsync(topic.StreamId, topic.TopicId, token),
                groups => groups.Select(ConsumerGroupSummaryResult.From).ToList()),
            "get_consumer_groups_page" => Run<ConsumerGroupsPageArgs, Page<ConsumerGroupResponse>>(args,
                page => client.GetConsumerGroupsPageAsync(page.StreamId, page.TopicId, page.Query, token),
                page => Canonical.Page(page, ConsumerGroupSummaryResult.From)),
            "delete_consumer_group" => Run<ConsumerGroupArgs>(args,
                group => client.DeleteConsumerGroupAsync(group.StreamId, group.TopicId, group.GroupId, token)),
            "join_consumer_group" => Run<ConsumerGroupArgs>(args,
                group => client.JoinConsumerGroupAsync(group.StreamId, group.TopicId, group.GroupId, token)),
            "leave_consumer_group" => Run<ConsumerGroupArgs>(args,
                group => client.LeaveConsumerGroupAsync(group.StreamId, group.TopicId, group.GroupId, token)),
            "store_consumer_offset" => Run<StoreConsumerOffsetArgs>(args, store => client.StoreOffsetAsync(
                store.Consumer, store.StreamId, store.TopicId, store.Offset, store.PartitionId, token)),
            "get_consumer_offset" => Run<ConsumerOffsetArgs, OffsetResponse?>(args,
                offset => client.GetOffsetAsync(offset.Consumer, offset.StreamId, offset.TopicId, offset.PartitionId,
                    token),
                offset => offset is null ? null : ConsumerOffsetResult.From(offset)),
            "delete_consumer_offset" => Run<ConsumerOffsetArgs>(args, offset => client.DeleteOffsetAsync(
                offset.Consumer, offset.StreamId, offset.TopicId, offset.PartitionId, token)),
            "store_consumer_position" => Run<ConsumerPositionArgs>(args, position =>
                client.StoreConsumerPositionAsync(position.Consumer, position.StreamId, position.TopicId,
                    entity.CheckpointAt(position.Checkpoint.Message), token)),
            "delete_consumer_position" => Run<ConsumerPositionArgs>(args, position =>
                client.DeleteConsumerPositionAsync(position.Consumer, position.StreamId, position.TopicId,
                    entity.CheckpointAt(position.Checkpoint.Message), token)),
            "build_reader" or "build_consumer" when saveAs is null => Failure($"{method} needs save_as"),
            "build_reader" => Run<BuildReaderArgs>(args, async build =>
                await agent.KeepAsync(saveAs!, new ReaderEntity(await BuildReaderAsync(client, build, token)), token)),
            "build_consumer" => Run<BuildConsumerArgs>(args, async build =>
                await agent.KeepAsync(saveAs!, new ConsumerEntity(await BuildConsumerAsync(client, build, token)),
                    token)),
            "resolve_operation" => Run<ResolveOperationArgs>(args, resolve => client.ResolveOperationAsync(
                resolve.OperationId,
                resolve.DeadlineMs is { } deadline ? Arguments.Milliseconds(deadline) : DefaultResolveDeadline,
                token)),
            "abandon_operation" => Run<AbandonOperationArgs>(args,
                abandon => client.AbandonOperationAsync(abandon.OperationId)),
            "send_binary_request" => Run<BinaryRequestArgs, byte[]>(args,
                request => client.SendBinaryRequestAsync(request.Code, Convert.FromHexString(request.PayloadHex),
                    token),
                reply => new RawResult(Convert.ToHexStringLower(reply))),
            "send_binary_request_to_replica" => Run<BinaryRequestToReplicaArgs, byte[]>(args,
                request => client.SendBinaryRequestToReplicaAsync(request.Code,
                    Convert.FromHexString(request.PayloadHex), request.Replica, token),
                reply => new RawResult(Convert.ToHexStringLower(reply))),
            "get_me" => Run<NoArgs, ClientResponse?>(args, _ => client.GetMeAsync(token),
                me => me is null ? null : ClientInfoDetailsResult.From(me)),
            "get_client" => Run<ClientArgs, ClientResponse?>(args,
                lookup => client.GetClientByIdAsync(lookup.ClientId, token),
                found => found is null ? null : ClientInfoDetailsResult.From(found)),
            "get_clients" => Run<NoArgs, IReadOnlyList<ClientResponse>>(args, _ => client.GetClientsAsync(token),
                clients => clients.Select(ClientInfoResult.From).ToList()),
            "get_stats" => Run<NoArgs, StatsResponse?>(args, _ => client.GetStatsAsync(token),
                stats => stats is null ? null : StatsResult.From(stats)),
            "snapshot" => Run<SnapshotArgs, byte[]>(args,
                snapshot => client.GetSnapshotAsync(snapshot.Compression, [.. snapshot.SnapshotTypes], token),
                archive => new SnapshotResult(Convert.ToHexStringLower(archive))),
            "describe_options" => Run<DescribeOptionsArgs, IReadOnlyList<OptionSpec>>(args,
                describe => client.DescribeOptionsAsync(describe.Scope, token),
                specs => specs.Select(OptionSpecResult.From).ToList()),
            "create_user" => Run<CreateUserArgs, UserResponse?>(args, create => client.CreateUserAsync(
                    create.Username, create.Password, create.Status, BuildPermissions(create.Permissions),
                    token: token),
                user => user is null ? null : UserDetailsResult.From(user)),
            "get_user" => Run<UserArgs, UserResponse?>(args, user => client.GetUserAsync(user.UserId, token),
                user => user is null ? null : UserDetailsResult.From(user)),
            "get_users" => Run<NoArgs, IReadOnlyList<UserResponse>>(args, _ => client.GetUsersAsync(token),
                users => users.Select(UserResult.From).ToList()),
            "get_users_page" => Run<NamedPageArgs, Page<UserResponse>>(args,
                page => client.GetUsersPageAsync(page.Query, token), page => Canonical.Page(page, UserResult.From)),
            "update_user" => Run<UpdateUserArgs>(args, update => client.UpdateUserAsync(update.UserId,
                new UserUpdate { Username = update.Username, Status = update.Status }, token)),
            "update_permissions" => Run<UpdatePermissionsArgs>(args, update => client.UpdatePermissionsAsync(
                update.UserId, BuildPermissions(update.Permissions), token)),
            "change_password" => Run<ChangePasswordArgs>(args, change => client.ChangePasswordAsync(change.UserId,
                change.CurrentPassword, change.NewPassword, token)),
            "delete_user" => Run<UserArgs>(args, user => client.DeleteUserAsync(user.UserId, token)),
            "get_personal_access_tokens" => Run<NoArgs, IReadOnlyList<PersonalAccessTokenResponse>>(args,
                _ => client.GetPersonalAccessTokensAsync(token),
                accessTokens => accessTokens.Select(PersonalAccessTokenResult.From).ToList()),
            "create_personal_access_token" => Run<CreatePersonalAccessTokenArgs, RawPersonalAccessToken?>(args,
                create => client.CreatePersonalAccessTokenAsync(create.Name, create.Expiry.Value, token),
                raw => raw is null ? null : new RawPersonalAccessTokenResult(raw.Token)),
            "delete_personal_access_token" => Run<PersonalAccessTokenArgs>(args,
                accessToken => client.DeletePersonalAccessTokenAsync(accessToken.Name, token)),
            "get_metadata_changes" => Run<MetadataChangesArgs, MetadataChanges>(args,
                changes => client.GetMetadataChangesAsync(MetadataQuery(changes), token), MetadataView.Changes),
            "retire_geo_origin" => Run<RetireGeoOriginArgs>(args,
                retire => client.RetireGeoOriginAsync(retire.Origin, token)),
            "get_connection_info" => Run<NoArgs, string>(args, _ => Task.FromResult(client.GetCurrentAddress()),
                address => new ConnectionInfoResult(address)),
            "get_cluster_metadata" => Run<NoArgs, ClusterMetadata?>(args, _ => client.GetClusterMetadataAsync(token),
                metadata => metadata is null ? null : ClusterMetadataResult.From(metadata)),
            "get_cluster_identity" => Run<NoArgs, ClusterIdentity>(args, _ => client.GetClusterIdentityAsync(token),
                identity => identity),
            "get_cluster_members_page" => Run<PageQuery, ClusterMembers>(args,
                page => client.GetClusterMembersPageAsync(page, token), members => Canonical.Cluster(members, "members")),
            "get_cluster_operation" => Run<ClusterOperationArgs, ClusterOperation>(args,
                query => client.GetClusterOperationAsync(query.Selector, query.Query, token),
                operation => Canonical.Cluster(operation, "groups")),
            "admit_cluster_node" => Run<AdmitClusterNodeArgs, ClusterMutation>(args,
                request => client.AdmitClusterNodeAsync(new AdmitClusterNode(ClusterId.Parse(request.RequestId),
                    request.ExpectedRevision, request.RequestedSlot, request.Endpoint.Endpoint, request.Rack,
                    request.GrantVerifier, request.ExpiresAtUs), token), result => result),
            "cancel_cluster_operation" => Run<CancelClusterOperationArgs, ClusterMutation>(args,
                request => client.CancelClusterOperationAsync(new CancelClusterOperation(ClusterId.Parse(request.RequestId),
                    request.ExpectedRevision, request.OperationId), token), result => result),
            "move_cluster_partition" => Run<MoveClusterPartition, ClusterMutation>(args,
                request => client.MoveClusterPartitionAsync(request, token), result => result),
            "evacuate_cluster_node" => Run<EvacuateClusterNode, ClusterMutation>(args,
                request => client.EvacuateClusterNodeAsync(request, token), result => result),
            "redistribute_cluster_nodes" => Run<RedistributeClusterNodes, ClusterMutation>(args,
                request => client.RedistributeClusterNodesAsync(request, token), result => result),
            "replace_cluster_node" => Run<ReplaceClusterNode, ClusterMutation>(args,
                request => client.ReplaceClusterNodeAsync(request, token), result => result),
            "maintain_cluster_node" => Run<MaintainClusterNode, ClusterMutation>(args,
                request => client.MaintainClusterNodeAsync(request, token), result => result),
            "promote_metadata_voters" => Run<PromoteMetadataVoters, ClusterMutation>(args,
                request => client.PromoteMetadataVotersAsync(request, token), result => result),
            "remove_metadata_voter" => Run<RemoveMetadataVoter, ClusterMutation>(args,
                request => client.RemoveMetadataVoterAsync(request, token), result => result),
            "activate_release" => Run<ActivateRelease, ClusterMutation>(args,
                request => client.ActivateReleaseAsync(request, token), result => result),
            "next" => Failure("next is a reader or consumer method"),
            _ => Unsupported($"the method {method}")
        };
    }

    private static Task<Reply> CreateTopicAsync(IIggyClient client, JsonElement args, CancellationToken token)
    {
        return Run<CreateTopicArgs, TopicResponse?>(args, create => client.CreateTopicAsync(create.StreamId,
                create.Name, create.PartitionsCount ?? DefaultPartitionsCount, new TopicOptions
                {
                    MessageExpiry = create.MessageExpiry?.Value,
                    MaxTopicSize = create.MaxTopicSize?.Value
                }, token),
            topic => topic is null ? null : TopicDetailsResult.From(topic));
    }

    private static Task<Reply> PollMessagesAsync(ClientEntity entity, JsonElement args, Polls polls,
        CancellationToken token)
    {
        return Run<PollMessagesArgs, PolledMessages>(args, async poll =>
            {
                var polled = await entity.Client.PollMessagesAsync(poll.StreamId, poll.TopicId, poll.PartitionId,
                    poll.Consumer ?? DefaultConsumer, poll.Strategy, ReadOptions(poll.Commit, poll.MaxWaitMs) with
                    {
                        Count = poll.Count,
                        MinCount = poll.MinCount ?? new PollOptions().MinCount
                    }, token);
                polls.Add(entity, polled);
                return polled;
            },
            PolledMessagesResult.From);
    }

    private static async Task<PartitionReader> BuildReaderAsync(IIggyClient client, BuildReaderArgs build,
        CancellationToken token)
    {
        var builder = client.Reader(build.StreamId, build.TopicId, build.Consumer ?? DefaultConsumer)
            .WithOptions(ReadOptions(build.Commit, build.MaxWaitMs));
        if (build.Partitions is { } partitions)
        {
            builder.WithPartitions([.. partitions]);
        }

        if (build.Start is { } start)
        {
            builder.WithStart(start);
        }

        return await builder.BuildAsync(token);
    }

    private static async Task<IggyConsumer> BuildConsumerAsync(IIggyClient client, BuildConsumerArgs build,
        CancellationToken token)
    {
        var options = ReadOptions(build.Commit, build.MaxWaitMs);
        var consumer = new IggyConsumer(client, new IggyConsumerConfig
        {
            StreamId = build.StreamId,
            TopicId = build.TopicId,
            Consumer = Consumer.Group(build.Group),
            PollOptions = build.Count is { } count ? options with { Count = count } : options,
            CreateConsumerGroupIfNotExists = false
        }, NullLoggerFactory.Instance);
        try
        {
            await consumer.InitAsync(token);
            return consumer;
        }
        catch
        {
            await consumer.DisposeAsync();
            throw;
        }
    }

    /// <summary>The defaults of the SDK's poll options, with the commit policy and the wait of the call.</summary>
    private static PollOptions ReadOptions(CommitPolicy? commit, ulong? maxWaitMs)
    {
        return new PollOptions
        {
            Commit = commit ?? CommitPolicy.Manual,
            MaxWait = Arguments.Milliseconds(maxWaitMs ?? 0)
        };
    }

    // Raw names reach the server as given, as in the Rust and Go agents, so the server and not a table of the
    // client judges each key.
    private static HashSet<string>? RawReset(IReadOnlyList<string>? reset)
    {
        return reset is { Count: > 0 } ? [.. reset] : null;
    }

    private static Message BuildMessage(MessageArg message)
    {
        var payload = (message.Payload, message.PayloadHex) switch
        {
            ({ } text, null) => Encoding.UTF8.GetBytes(text),
            (null, { } hex) => Convert.FromHexString(hex),
            _ => throw new FormatException("A message needs exactly one of payload and payload_hex.")
        };
        // Id 0 lets the SDK pick the id.
        var id = message.Id is { } idText
            ? UInt128.Parse(idText, NumberStyles.None, CultureInfo.InvariantCulture)
            : UInt128.Zero;
        Dictionary<HeaderKey, HeaderValue>? headers = message.Headers is { Count: > 0 } entries
            ? entries.ToDictionary(entry => ValueText.DecodeKey(entry.Key.Kind, entry.Key.Value),
                entry => ValueText.Decode(entry.Value.Kind, entry.Value.Value))
            : null;
        return new Message(id, payload, headers);
    }

    private static Permissions? BuildPermissions(PermissionsArg? permissions)
    {
        if (permissions is null)
        {
            return null;
        }

        var global = permissions.Global ?? new GlobalPermissionsArg();
        return new Permissions
        {
            Global = new GlobalPermissions
            {
                ManageServers = global.ManageServers,
                ReadServers = global.ReadServers,
                ManageUsers = global.ManageUsers,
                ReadUsers = global.ReadUsers,
                ManageStreams = global.ManageStreams,
                ReadStreams = global.ReadStreams,
                ManageTopics = global.ManageTopics,
                ReadTopics = global.ReadTopics,
                PollMessages = global.PollMessages,
                SendMessages = global.SendMessages
            }
        };
    }

    private static MetadataChangesQuery MetadataQuery(MetadataChangesArgs changes)
    {
        var query = new MetadataChangesQuery { Start = changes.Start, Groups = changes.Groups ?? [] };
        return changes.Limit is { } limit ? query with { Limit = limit } : query;
    }

    private static Task<Reply> Unsupported(string reason)
    {
        return Task.FromResult<Reply>(new Reply.Unsupported(reason));
    }

    private static Task<Reply> Failure(string reason)
    {
        return Task.FromResult<Reply>(new Reply.Failure(reason));
    }

    private static Task<Reply> Run<TArgs>(JsonElement args, Func<TArgs, Task> call)
    {
        return Run<TArgs, object?>(args, async decoded =>
        {
            await call(decoded);
            return null;
        }, _ => null);
    }

    private static async Task<Reply> Run<TArgs, TValue>(JsonElement args, Func<TArgs, Task<TValue>> call,
        Func<TValue, object?> canonical)
    {
        TArgs decoded;
        try
        {
            decoded = Arguments.Read<TArgs>(args);
        }
        catch (UnsupportedArgumentException error)
        {
            return new Reply.Unsupported(error.Message);
        }
        catch (Exception error)
        {
            // The SDK refuses some arguments itself, such as an empty name.
            return Reply.FromException(error);
        }

        TValue value;
        try
        {
            value = await call(decoded);
        }
        catch (UnsupportedArgumentException error)
        {
            return new Reply.Unsupported(error.Message);
        }
        catch (Exception error)
        {
            return Reply.FromException(error);
        }

        try
        {
            return new Reply.Result(canonical(value) is { } result ? Canonical.Node(result) : null);
        }
        catch (Exception error)
        {
            return new Reply.Failure($"result: {error.Message}");
        }
    }
}
