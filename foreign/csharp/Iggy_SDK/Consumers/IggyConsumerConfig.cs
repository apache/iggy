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

using Apache.Iggy.Configuration;
using Apache.Iggy.Contracts;
using Apache.Iggy.Enums;
using Apache.Iggy.Kinds;
using Microsoft.Extensions.Logging;

namespace Apache.Iggy.Consumers;

/// <summary>
///     Configuration for a typed Iggy consumer that deserializes messages to type T
/// </summary>
/// <typeparam name="T">The type to deserialize messages to</typeparam>
public class IggyConsumerConfig<T> : IggyConsumerConfig
{
    /// <summary>
    ///     Gets or sets the deserializer used to convert message payloads to type T.
    ///     This property is required and cannot be null. The builder will validate that a deserializer
    ///     is provided before creating the consumer instance.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    ///     Thrown during consumer build if this property is null.
    /// </exception>
    public required IDeserializer<T> Deserializer { get; set; }
}

/// <summary>
///     Configuration settings for an Iggy consumer
/// </summary>
public class IggyConsumerConfig
{
    /// <inheritdoc cref="ReaderSettings.RejoinCheck" />
    internal Func<CancellationToken, Task>? RejoinCheck { get; init; }

    /// <summary>A copy that later changes of this configuration do not reach.</summary>
    internal IggyConsumerConfig Copy()
    {
        return (IggyConsumerConfig)MemberwiseClone();
    }

    /// <summary>
    ///     Whether to create a new Iggy client internally. If false, an existing client should be provided.
    /// </summary>
    public bool CreateIggyClient { get; set; }

    /// <summary>
    ///     The protocol to use for communication (TCP or HTTP)
    /// </summary>
    public Protocol Protocol { get; set; }

    /// <summary>
    ///     The server address to connect to
    /// </summary>
    public string Address { get; set; } = string.Empty;

    /// <summary>
    ///     The username for authentication
    /// </summary>
    public string Login { get; set; } = string.Empty;

    /// <summary>
    ///     The password for authentication
    /// </summary>
    public string Password { get; set; } = string.Empty;

    /// <summary>
    ///     Personal access token used instead of <see cref="Login" /> and <see cref="Password" /> when creating
    ///     the client. Takes precedence over them when set.
    /// </summary>
    public string PersonalAccessToken { get; set; } = string.Empty;

    /// <summary>
    ///     The size of the receive buffer in bytes. When null, the size is not set on the socket, so the
    ///     operating system default is used. On Linux, this keeps TCP auto-tuning enabled. The initial size
    ///     is the middle value in <c>/proc/sys/net/ipv4/tcp_rmem</c>.
    /// </summary>
    public int? ReceiveBufferSize { get; set; } = null;

    /// <summary>
    ///     The size of the send buffer in bytes. When null, the size is not set on the socket, so the
    ///     operating system default is used. On Linux, this keeps TCP auto-tuning enabled. The initial size
    ///     is the middle value in <c>/proc/sys/net/ipv4/tcp_wmem</c>.
    /// </summary>
    public int? SendBufferSize { get; set; } = null;

    /// <summary>
    ///     The identifier of the stream to consume from
    /// </summary>
    public Identifier StreamId { get; set; }

    /// <summary>
    ///     The identifier of the topic to consume from
    /// </summary>
    public Identifier TopicId { get; set; }

    /// <summary>
    ///     The partitions of a standalone consumer. A consumer group reads the assignment of its member and refuses
    ///     partitions here.
    /// </summary>
    public IReadOnlyList<uint> Partitions { get; set; } = [];

    /// <summary>
    ///     The consumer configuration (single consumer or consumer group)
    /// </summary>
    public Consumer Consumer { get; set; }

    /// <summary>
    ///     The polling strategy defining from where to start consuming messages
    /// </summary>
    public PollingStrategy PollingStrategy { get; set; } = PollingStrategy.Next();

    /// <summary>
    ///     The name of the consumer group (used when consumer ID is numeric)
    /// </summary>
    public string? ConsumerGroupName { get; set; }

    /// <summary>
    ///     Whether to create the consumer group if it doesn't exist. Default is true.
    /// </summary>
    public bool CreateConsumerGroupIfNotExists { get; set; } = true;

    /// <summary>
    ///     The limits of each read and the commit policy. By default a read waits up to 5 seconds for messages,
    ///     returns up to 1000 messages and 1 MiB, and nothing is stored: commit
    ///     <see cref="ReceivedMessage.Checkpoint" /> with <see cref="IggyConsumer.CommitAsync" />, or choose
    ///     <see cref="CommitPolicy.OnRead" /> or <see cref="CommitPolicy.Auto" />.
    /// </summary>
    public PollOptions PollOptions { get; set; } = new() { MaxWait = TimeSpan.FromSeconds(5) };

    /// <summary>
    ///     Optional logger factory for creating loggers
    /// </summary>
    public ILoggerFactory? LoggerFactory { get; set; }

    /// <summary>
    ///     Gets or sets the reconnection settings to control the behavior of the iggy client
    ///     in case of a disconnect or network failure.
    ///     This property is optional and can be null. If null, the default <see cref="Configuration.ReconnectionSettings" />
    ///     apply.
    /// </summary>
    public ReconnectionSettings? ReconnectionSettings { get; set; }

    /// <summary>
    ///     Interval between the pings the created client sends to keep an idle session alive.
    ///     See <see cref="IggyClientConfigurator.HeartbeatInterval" />.
    /// </summary>
    public TimeSpan HeartbeatInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    ///     The rack or zone of the created client, null for none.
    ///     See <see cref="IggyClientConfigurator.ClientRack" />.
    /// </summary>
    public string? ClientRack { get; set; }

    /// <summary>The wait before a refused partition reads again. Null keeps the default of the reader.</summary>
    internal TimeSpan? RetryInterval { get; set; }
}
