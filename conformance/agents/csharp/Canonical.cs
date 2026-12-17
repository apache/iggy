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

// The canonical result forms of core/conformance/src/canonical.rs. The orchestrator decodes each result into its
// form and refuses any field that the form does not have. Every ulong of a form is a u64 field of RESULT_FIELDS in
// core/conformance/src/wire.rs, so it is written as decimal text.

using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using System.Text.Unicode;
using Apache.Iggy.Consumers;
using Apache.Iggy.Contracts;
using Apache.Iggy.Contracts.Auth;
using Apache.Iggy.Enums;
using Apache.Iggy.Headers;

namespace Apache.Iggy.ConformanceAgent;

internal static class Canonical
{
    internal static readonly JsonSerializerOptions Json = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower,
        Converters = { new U64TextConverter() }
    };

    private static readonly JsonSerializerOptions ClusterJson = new(Json)
    {
        Converters = { new JsonStringEnumConverter(JsonNamingPolicy.SnakeCaseLower) }
    };

    internal static JsonNode Cluster<T>(T value, string page)
    {
        var result = JsonSerializer.SerializeToNode(value, ClusterJson)!;
        if (result[page]?["next"] is null)
        {
            result[page]!.AsObject().Remove("next");
        }
        return result;
    }

    internal static JsonNode? Node<T>(T value)
    {
        return JsonSerializer.SerializeToNode(value, Json);
    }

    internal static PageResult<TResult> Page<TItem, TResult>(Page<TItem> page, Func<TItem, TResult> item)
    {
        return new PageResult<TResult>([.. page.Items.Select(item)], page.Next?.ToString());
    }

    internal static ulong Micros(DateTimeOffset time)
    {
        return (ulong)((time - DateTimeOffset.UnixEpoch).Ticks / TimeSpan.TicksPerMicrosecond);
    }

    internal static string StatusName(UserStatus status)
    {
        return status == UserStatus.Inactive ? "inactive" : "active";
    }

    /// <summary>The name of the transport byte of a client info, as the Rust SDK writes it.</summary>
    internal static string TransportName(ClientTransport transport)
    {
        return transport switch
        {
            ClientTransport.Tcp => "TCP",
            ClientTransport.Quic => "QUIC",
            ClientTransport.Http => "HTTP",
            ClientTransport.WebSocket => "WebSocket",
            ClientTransport.Ipc => "IPC",
            _ => "Unknown"
        };
    }

    /// <summary>The options that a client set and the options that the server derived, in one map.</summary>
    internal static SortedDictionary<string, OptionEntry> Options(Dictionary<HeaderKey, HeaderValue>? explicitOptions,
        Dictionary<HeaderKey, HeaderValue>? derivedOptions)
    {
        var options = new SortedDictionary<string, OptionEntry>(StringComparer.Ordinal);
        foreach (var (entries, isExplicit) in new[] { (derivedOptions, false), (explicitOptions, true) })
        {
            foreach (var (key, value) in entries ?? [])
            {
                options[KeyText(key)] = new OptionEntry(ValueText.Encode(value), ValueText.KindName(value.Kind),
                    isExplicit);
            }
        }

        return options;
    }

    internal static string KeyText(HeaderKey key)
    {
        return Encoding.UTF8.GetString(key.Value);
    }
}

internal sealed record OptionEntry(string Value, string Kind, bool Explicit);

internal sealed record IdentityResult(uint UserId);

internal sealed record StreamResult(
    uint Id,
    string Name,
    ulong CreatedAt,
    ulong SizeBytes,
    ulong MessagesCount,
    uint TopicsCount,
    IReadOnlyDictionary<string, OptionEntry> Options)
{
    internal static StreamResult From(StreamResponse stream)
    {
        return new StreamResult(stream.Id, stream.Name, Canonical.Micros(stream.CreatedAt), stream.Size,
            stream.MessagesCount, stream.TopicsCount, Canonical.Options(stream.Options, stream.DerivedOptions));
    }
}

internal sealed record StreamDetailsResult(
    uint Id,
    string Name,
    ulong CreatedAt,
    ulong SizeBytes,
    ulong MessagesCount,
    uint TopicsCount,
    IReadOnlyList<TopicResult> Topics,
    IReadOnlyDictionary<string, OptionEntry> Options)
{
    internal static StreamDetailsResult From(StreamResponse stream)
    {
        return new StreamDetailsResult(stream.Id, stream.Name, Canonical.Micros(stream.CreatedAt), stream.Size,
            stream.MessagesCount, stream.TopicsCount, [.. stream.Topics.Select(TopicResult.From)],
            Canonical.Options(stream.Options, stream.DerivedOptions));
    }
}

internal sealed record TopicResult(
    uint Id,
    string Name,
    ulong CreatedAt,
    ulong SizeBytes,
    ulong MessagesCount,
    uint PartitionsCount,
    IReadOnlyDictionary<string, OptionEntry> Options)
{
    internal static TopicResult From(TopicResponse topic)
    {
        return new TopicResult(topic.Id, topic.Name, Canonical.Micros(topic.CreatedAt), topic.Size,
            topic.MessagesCount, topic.PartitionsCount, Canonical.Options(topic.Options, topic.DerivedOptions));
    }
}

internal sealed record TopicDetailsResult(
    uint Id,
    string Name,
    ulong CreatedAt,
    ulong SizeBytes,
    ulong MessagesCount,
    uint PartitionsCount,
    IReadOnlyList<PartitionResult>? Partitions,
    IReadOnlyDictionary<string, OptionEntry> Options)
{
    internal static TopicDetailsResult From(TopicResponse topic)
    {
        return new TopicDetailsResult(topic.Id, topic.Name, Canonical.Micros(topic.CreatedAt), topic.Size,
            topic.MessagesCount, topic.PartitionsCount, topic.Partitions?.Select(PartitionResult.From).ToList(),
            Canonical.Options(topic.Options, topic.DerivedOptions));
    }
}

internal sealed record PartitionResult(
    uint Id,
    ulong CreatedAt,
    uint SegmentsCount,
    ulong CurrentOffset,
    ulong SizeBytes,
    ulong MessagesCount)
{
    internal static PartitionResult From(PartitionResponse partition)
    {
        return new PartitionResult(partition.Id, Canonical.Micros(partition.CreatedAt), partition.SegmentsCount,
            partition.CurrentOffset, partition.Size, partition.MessagesCount);
    }
}

internal sealed record PolledMessagesResult(
    uint PartitionId,
    ulong CurrentOffset,
    uint Count,
    IReadOnlyList<MessageResult> Messages)
{
    // The SDK checks the count of the reply against its messages and keeps only the messages.
    internal static PolledMessagesResult From(PolledMessages polled)
    {
        return new PolledMessagesResult(polled.PartitionId, polled.CurrentOffset, (uint)polled.Messages.Count,
            [.. polled.Messages.Select(MessageResult.From)]);
    }
}

internal sealed record MessageResult(
    ulong Offset,
    string Id,
    ulong Timestamp,
    ulong OriginTimestamp,
    ulong Checksum,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    string? Payload,
    string PayloadHex,
    IReadOnlyList<HeaderEntry> Headers)
{
    internal static MessageResult From(MessageResponse message)
    {
        var header = message.Header;
        return new MessageResult(header.Offset, header.Id.ToString(), Canonical.Micros(header.Timestamp),
            header.OriginTimestamp, header.Checksum,
            Utf8.IsValid(message.Payload) ? Encoding.UTF8.GetString(message.Payload) : null,
            Convert.ToHexStringLower(message.Payload), HeaderEntries(message.UserHeaders));
    }

    // A key has a kind of its own, so a raw key and a string key with the same bytes are two headers.
    private static List<HeaderEntry> HeaderEntries(Dictionary<HeaderKey, HeaderValue>? headers)
    {
        return
        [
            .. (headers ?? []).Select(header => new HeaderEntry(
                new HeaderText(ValueText.KindName(header.Key.Kind), ValueText.Encode(header.Key)),
                new HeaderText(ValueText.KindName(header.Value.Kind), ValueText.Encode(header.Value))))
        ];
    }
}

/// <summary>One user header, in the result of a poll and in the arguments of a send.</summary>
internal sealed record HeaderEntry(HeaderText Key, HeaderText Value);

/// <summary>A header key or value in its reversible text form.</summary>
internal sealed record HeaderText(string Kind, string Value);

internal sealed record ConsumerGroupResult(
    uint Id,
    string Name,
    uint PartitionsCount,
    uint MembersCount,
    IReadOnlyList<MemberResult>? Members)
{
    internal static ConsumerGroupResult From(ConsumerGroupResponse group)
    {
        return new ConsumerGroupResult(group.Id, group.Name, group.PartitionsCount, group.MembersCount,
            group.Members?.Select(MemberResult.From).ToList());
    }
}

internal sealed record MemberResult(uint Id, uint PartitionsCount, IReadOnlyList<uint> Partitions)
{
    internal static MemberResult From(ConsumerGroupMember member)
    {
        return new MemberResult(member.Id, member.PartitionsCount, member.Partitions);
    }
}

internal sealed record ConsumerGroupSummaryResult(uint Id, string Name, uint PartitionsCount, uint MembersCount)
{
    internal static ConsumerGroupSummaryResult From(ConsumerGroupResponse group)
    {
        return new ConsumerGroupSummaryResult(group.Id, group.Name, group.PartitionsCount, group.MembersCount);
    }
}

internal sealed record ConsumerOffsetResult(uint PartitionId, ulong CurrentOffset, ulong StoredOffset)
{
    internal static ConsumerOffsetResult From(OffsetResponse offset)
    {
        return new ConsumerOffsetResult(offset.PartitionId, offset.CurrentOffset, offset.StoredOffset);
    }
}

internal sealed record RawResult(string PayloadHex);

internal sealed record OptionSpecResult(
    string Key,
    string Kind,
    bool Updatable,
    bool Resettable,
    bool Secret,
    bool ReadOnly,
    bool Critical)
{
    internal static OptionSpecResult From(OptionSpec spec)
    {
        return new OptionSpecResult(spec.Key, ValueText.KindName(spec.Kind), spec.Updatable, spec.Resettable,
            spec.Secret, spec.ReadOnly, spec.Critical);
    }
}

internal sealed record UserResult(
    uint Id,
    string Username,
    string Status,
    ulong CreatedAt,
    IReadOnlyDictionary<string, OptionEntry> Options)
{
    internal static UserResult From(UserResponse user)
    {
        return new UserResult(user.Id, user.Username, Canonical.StatusName(user.Status), user.CreatedAt,
            Canonical.Options(user.Options, user.DerivedOptions));
    }
}

internal sealed record UserDetailsResult(
    uint Id,
    string Username,
    string Status,
    ulong CreatedAt,
    PermissionsResult? Permissions,
    IReadOnlyDictionary<string, OptionEntry> Options)
{
    internal static UserDetailsResult From(UserResponse user)
    {
        return new UserDetailsResult(user.Id, user.Username, Canonical.StatusName(user.Status), user.CreatedAt,
            user.Permissions is { } permissions ? PermissionsResult.From(permissions) : null,
            Canonical.Options(user.Options, user.DerivedOptions));
    }
}

/// <summary>Global permissions only. Stream permissions are not in format 1.</summary>
internal sealed record PermissionsResult(GlobalPermissionsResult Global)
{
    internal static PermissionsResult From(Permissions permissions)
    {
        return new PermissionsResult(GlobalPermissionsResult.From(permissions.Global));
    }
}

internal sealed record GlobalPermissionsResult(
    bool ManageServers,
    bool ReadServers,
    bool ManageUsers,
    bool ReadUsers,
    bool ManageStreams,
    bool ReadStreams,
    bool ManageTopics,
    bool ReadTopics,
    bool PollMessages,
    bool SendMessages)
{
    internal static GlobalPermissionsResult From(GlobalPermissions global)
    {
        return new GlobalPermissionsResult(global.ManageServers, global.ReadServers, global.ManageUsers,
            global.ReadUsers, global.ManageStreams, global.ReadStreams, global.ManageTopics, global.ReadTopics,
            global.PollMessages, global.SendMessages);
    }
}

internal sealed record PersonalAccessTokenResult(string Name, ulong? ExpiryAt)
{
    internal static PersonalAccessTokenResult From(PersonalAccessTokenResponse accessToken)
    {
        return new PersonalAccessTokenResult(accessToken.Name,
            accessToken.ExpiryAt is { } expiryAt ? Canonical.Micros(expiryAt) : null);
    }
}

internal sealed record RawPersonalAccessTokenResult(string Token);

internal sealed record ReceivedMessageResult(uint PartitionId, MessageResult Message)
{
    internal static ReceivedMessageResult From(ReceivedMessage received)
    {
        return new ReceivedMessageResult(received.PartitionId, MessageResult.From(received.Message));
    }
}

internal sealed record ConnectionInfoResult(string ServerAddress);

internal sealed record ClientInfoResult(
    uint ClientId,
    uint? UserId,
    string Address,
    string Transport,
    uint ConsumerGroupsCount)
{
    internal static ClientInfoResult From(ClientResponse client)
    {
        return new ClientInfoResult(client.ClientId, client.UserId, client.Address,
            Canonical.TransportName(client.Transport), client.ConsumerGroupsCount);
    }
}

internal sealed record ClientInfoDetailsResult(
    uint ClientId,
    uint? UserId,
    string Address,
    string Transport,
    uint ConsumerGroupsCount,
    IReadOnlyList<ClientConsumerGroupResult> ConsumerGroups)
{
    internal static ClientInfoDetailsResult From(ClientResponse client)
    {
        return new ClientInfoDetailsResult(client.ClientId, client.UserId, client.Address,
            Canonical.TransportName(client.Transport), client.ConsumerGroupsCount,
            [.. client.ConsumerGroups.Select(ClientConsumerGroupResult.From)]);
    }
}

internal sealed record ClientConsumerGroupResult(uint StreamId, uint TopicId, uint GroupId)
{
    internal static ClientConsumerGroupResult From(ConsumerGroupInfo group)
    {
        return new ClientConsumerGroupResult(group.StreamId, group.TopicId, group.GroupId);
    }
}

internal sealed record StatsResult(
    uint ProcessId,
    double CpuUsage,
    double TotalCpuUsage,
    ulong MemoryUsage,
    ulong TotalMemory,
    ulong AvailableMemory,
    ulong RunTime,
    ulong StartTime,
    ulong ReadBytes,
    ulong WrittenBytes,
    ulong MessagesSizeBytes,
    uint StreamsCount,
    uint TopicsCount,
    uint PartitionsCount,
    uint SegmentsCount,
    ulong MessagesCount,
    uint ClientsCount,
    uint ConsumerGroupsCount,
    string Hostname,
    string OsName,
    string OsVersion,
    string KernelVersion,
    string IggyServerVersion,
    uint? IggyServerSemver,
    IReadOnlyList<CacheMetricsResult> CacheMetrics,
    uint ThreadsCount,
    ulong FreeDiskSpace,
    ulong TotalDiskSpace,
    ulong OpenFilesCount,
    ulong OpenFilesLimit)
{
    internal static StatsResult From(StatsResponse stats)
    {
        return new StatsResult(stats.ProcessId, stats.CpuUsage, stats.TotalCpuUsage, stats.MemoryUsage,
            stats.TotalMemory, stats.AvailableMemory, stats.RunTime, Canonical.Micros(stats.StartTime),
            stats.ReadBytes, stats.WrittenBytes, stats.MessagesSizeBytes, stats.StreamsCount, stats.TopicsCount,
            stats.PartitionsCount, stats.SegmentsCount, stats.MessagesCount, stats.ClientsCount,
            stats.ConsumerGroupsCount, stats.Hostname, stats.OsName, stats.OsVersion, stats.KernelVersion,
            stats.IggyServerVersion,
            // The server sends 0 for a version that is not semantic, and the SDK keeps that 0.
            stats.IggyServerSemver == 0 ? null : stats.IggyServerSemver,
            [.. stats.CacheMetrics.Select(CacheMetricsResult.From)], stats.ThreadsCount, stats.FreeDiskSpace,
            stats.TotalDiskSpace, stats.OpenFilesCount, stats.OpenFilesLimit);
    }
}

internal sealed record CacheMetricsResult(
    uint StreamId,
    uint TopicId,
    uint PartitionId,
    ulong Hits,
    ulong Misses,
    double HitRatio)
{
    internal static CacheMetricsResult From(KeyValuePair<CacheMetricsKey, CacheMetrics> entry)
    {
        var (key, metrics) = entry;
        return new CacheMetricsResult(key.StreamId, key.TopicId, key.PartitionId, metrics.Hits, metrics.Misses,
            metrics.HitRatio);
    }
}

internal sealed record SnapshotResult(string PayloadHex);

/// <summary>The items of a page and the cursor of the next page in its text form, null on the last page.</summary>
internal sealed record PageResult<T>(IReadOnlyList<T> Items, string? Next);

internal sealed record ClusterMetadataResult(string Name, IReadOnlyList<ClusterNodeResult> Nodes)
{
    internal static ClusterMetadataResult From(ClusterMetadata metadata)
    {
        return new ClusterMetadataResult(metadata.Name, [.. metadata.Nodes.Select(ClusterNodeResult.From)]);
    }
}

internal sealed record ClusterNodeResult(
    byte ReplicaId,
    string Name,
    string Ip,
    EndpointsResult Endpoints,
    string Role,
    string Status)
{
    internal static ClusterNodeResult From(ClusterNode node)
    {
        return new ClusterNodeResult(node.ReplicaId, node.Name, node.Ip, EndpointsResult.From(node.Endpoints),
            node.Role.ToString().ToLowerInvariant(), node.Status.ToString().ToLowerInvariant());
    }
}

internal sealed record EndpointsResult(ushort Tcp, ushort Quic, ushort Http, ushort Websocket)
{
    internal static EndpointsResult From(TransportEndpoints endpoints)
    {
        return new EndpointsResult(endpoints.Tcp, endpoints.Quic, endpoints.Http, endpoints.WebSocket);
    }
}
