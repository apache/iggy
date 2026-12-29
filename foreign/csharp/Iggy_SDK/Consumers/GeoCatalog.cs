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

using System.Diagnostics.CodeAnalysis;
using Apache.Iggy.Contracts;
using Apache.Iggy.Enums;
using Apache.Iggy.Exceptions;
using Apache.Iggy.IggyClient;
using Apache.Iggy.Kinds;
using Apache.Iggy.Vsr;
using Microsoft.Extensions.Logging;

namespace Apache.Iggy.Consumers;

/// <summary>What a geo consumer needs of the <see cref="IggyConsumer" /> of one topic.</summary>
internal interface IGeoLogConsumer
{
    /// <summary>
    ///     Waits until the consumer holds a message, and hands nothing over, so the message does not count. False once
    ///     <paramref name="token" /> is canceled or the consumer shut down. Throws every read error.
    /// </summary>
    Task<bool> HoldAsync(CancellationToken token);

    /// <summary>Hands over a held message of <paramref name="log" /> without a wait. Never runs at the same time as <see cref="HoldAsync" />.</summary>
    bool TryTakeHeld(GeoOrigin origin, object log, [NotNullWhen(true)] out GeoReceivedMessage? message);

    void CountProcessed();
    Task CommitAsync(Checkpoint checkpoint, CancellationToken token);
    void Mark(Checkpoint checkpoint);
    Task SeekAsync(uint partitionId, PollingStrategy start, CancellationToken token);
    Task ShutdownAsync(CancellationToken token);
}

/// <summary>Finds and opens the topics of a geo consumer.</summary>
internal interface IGeoCatalog
{
    Task ConnectAsync(CancellationToken token);
    Task<LocalGeoTopic> FindLocalAsync(CancellationToken token);
    Task<IGeoLogConsumer> OpenLocalAsync(CancellationToken token);

    /// <summary>The current names of the stream and the topic.</summary>
    Task<GeoTopicNames> FindNamesAsync(CancellationToken token);

    /// <summary>Every shadow stream that the user may list.</summary>
    Task<IReadOnlyList<ShadowStream>> ListShadowStreamsAsync(CancellationToken token);

    /// <summary>
    ///     The topic of this name in <paramref name="shadow" />, null when the stream of that id has another name or
    ///     origin, or holds none.
    /// </summary>
    Task<ShadowTopic?> FindTopicAsync(ShadowStream shadow, string topic, CancellationToken token);

    /// <summary>
    ///     Opens the consumer of the topic that <see cref="FindTopicAsync" /> found. After a lost session the consumer
    ///     joins again only while that call still returns <paramref name="found" />.
    /// </summary>
    Task<IGeoLogConsumer> OpenShadowAsync(ShadowStream shadow, string topic, ShadowTopic found);
    Task CloseAsync();
}

internal readonly record struct GeoTopicNames(string Stream, string Topic);

internal readonly record struct ShadowStream(uint Id, string Name, string Origin);

/// <summary>Tells a topic from another one that took its name or its id.</summary>
internal readonly record struct ShadowTopic(uint Id, DateTimeOffset CreatedAt);

/// <summary><paramref name="ShadowOrigin" /> is set when the stream is a shadow stream.</summary>
internal readonly record struct LocalGeoTopic(GeoTopicNames Names, string? ShadowOrigin, bool IsGeo);

internal sealed class ClientGeoCatalog(
    IIggyClient client,
    IggyConsumerConfig config,
    string group,
    ILoggerFactory loggerFactory) : IGeoCatalog
{
    private readonly ILogger<ClientGeoCatalog> _logger = loggerFactory.CreateLogger<ClientGeoCatalog>();
    private bool _connected;

    public async Task ConnectAsync(CancellationToken token)
    {
        if (client is not IConsumerGroupAssignmentProvider)
        {
            throw new FeatureUnavailableException();
        }

        await client.ConnectAsync(token);
        if (!string.IsNullOrEmpty(config.Login) && !config.CreateIggyClient)
        {
            await client.LoginUserAsync(config.Login, config.Password, token);
        }

        _connected = true;
    }

    public async Task<LocalGeoTopic> FindLocalAsync(CancellationToken token)
    {
        var stream = await GetStreamAsync(token);
        var topic = await GetTopicAsync(token);
        return new LocalGeoTopic(new GeoTopicNames(stream.Name, topic.Name), stream.ShadowOrigin,
            topic.TopicType == TopicType.Geo);
    }

    public Task<IGeoLogConsumer> OpenLocalAsync(CancellationToken token)
    {
        return OpenAsync(config.StreamId, config.TopicId, config.CreateConsumerGroupIfNotExists, token);
    }

    public async Task<GeoTopicNames> FindNamesAsync(CancellationToken token)
    {
        var stream = config.StreamId.Kind == IdKind.String
            ? config.StreamId.GetString()
            : (await GetStreamAsync(token)).Name;
        var topic = config.TopicId.Kind == IdKind.String
            ? config.TopicId.GetString()
            : (await GetTopicAsync(token)).Name;
        return new GeoTopicNames(stream, topic);
    }

    public async Task<IReadOnlyList<ShadowStream>> ListShadowStreamsAsync(CancellationToken token)
    {
        var shadows = new List<ShadowStream>();
        PageCursor? cursor = null;
        do
        {
            var page = await client.GetStreamsPageAsync(new NamedPageQuery
            {
                Page = new PageQuery { Limit = PageQuery.MAX_LIMIT, Cursor = cursor },
                Name = IggyGeoConsumer.SHADOW_STREAM_PREFIX
            }, token);
            foreach (var stream in page.Items)
            {
                if (stream.ShadowOrigin is { } origin)
                {
                    shadows.Add(new ShadowStream(stream.Id, stream.Name, origin));
                }
            }

            cursor = page.Next;
        } while (cursor is not null);

        return shadows;
    }

    public async Task<ShadowTopic?> FindTopicAsync(ShadowStream shadow, string topic, CancellationToken token)
    {
        var streamId = Identifier.Numeric(shadow.Id);
        var stream = await client.GetStreamByIdAsync(streamId, token);
        // Another stream can take the id of a deleted one.
        if (stream is null || stream.Name != shadow.Name || stream.ShadowOrigin != shadow.Origin)
        {
            return null;
        }

        var count = 0;
        foreach (var held in stream.Topics)
        {
            count++;
            if (held.Name == topic)
            {
                return new ShadowTopic(held.Id, held.CreatedAt);
            }
        }

        if (count >= stream.TopicsCount)
        {
            return null;
        }

        var found = await client.GetTopicByIdAsync(streamId, Identifier.String(topic), token);
        return found is null ? null : new ShadowTopic(found.Id, found.CreatedAt);
    }

    /// <summary>
    ///     An application cannot create the group before the shadow topic appears, so a missing one is created here.
    ///     A cancel in the middle would leave a member that nobody owns, so nothing cancels it.
    ///     The ids let the reader leave its group after the peer renames the stream or the topic.
    /// </summary>
    public Task<IGeoLogConsumer> OpenShadowAsync(ShadowStream shadow, string topic, ShadowTopic found)
    {
        return OpenAsync(Identifier.Numeric(shadow.Id), Identifier.Numeric(found.Id), true, CancellationToken.None,
            async token =>
            {
                if (await FindTopicAsync(shadow, topic, token) != found)
                {
                    throw VsrError.Exception(VsrError.TOPIC_NAME_NOT_FOUND,
                        $"Stream {shadow.Name} no longer holds the topic {topic} that the consumer joined.");
                }
            });
    }

    public async Task CloseAsync()
    {
        if (!config.CreateIggyClient)
        {
            return;
        }

        try
        {
            if (_connected)
            {
                await client.LogoutUserAsync();
            }
        }
        catch (Exception error)
        {
            _logger.LogWarning(error, "The geo consumer could not log out its client.");
        }
        finally
        {
            try
            {
                client.Dispose();
            }
            catch (Exception error)
            {
                _logger.LogWarning(error, "The geo consumer could not dispose its client.");
            }
        }
    }

    private async Task<IGeoLogConsumer> OpenAsync(Identifier stream, Identifier topic, bool createsGroup,
        CancellationToken token, Func<CancellationToken, Task>? rejoinCheck = null)
    {
        var consumer = new IggyConsumer(client, new IggyConsumerConfig
        {
            StreamId = stream,
            TopicId = topic,
            Consumer = Consumer.Group(group),
            ConsumerGroupName = group,
            CreateConsumerGroupIfNotExists = createsGroup,
            PollingStrategy = config.PollingStrategy,
            PollOptions = config.PollOptions,
            RetryInterval = config.RetryInterval,
            RejoinCheck = rejoinCheck
        }, loggerFactory);
        await consumer.InitAsync(token);
        return consumer;
    }

    private async Task<StreamResponse> GetStreamAsync(CancellationToken token)
    {
        return await client.GetStreamByIdAsync(config.StreamId, token)
               ?? throw VsrError.Exception(VsrError.STREAM_ID_NOT_FOUND, $"Stream {config.StreamId} was not found.");
    }

    private async Task<TopicResponse> GetTopicAsync(CancellationToken token)
    {
        return await client.GetTopicByIdAsync(config.StreamId, config.TopicId, token)
               ?? throw VsrError.Exception(VsrError.TOPIC_ID_NOT_FOUND,
                   $"Topic {config.TopicId} of stream {config.StreamId} was not found.");
    }
}
