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

using Apache.Iggy.Contracts;

namespace Apache.Iggy.Consumers;

/// <summary>One message that an <see cref="IggyGeoConsumer" /> handed over.</summary>
public sealed class GeoReceivedMessage
{
    /// <summary>Where the message was written. Offsets and order hold within one origin and partition.</summary>
    public required GeoOrigin Origin { get; init; }

    /// <summary>The message with its header, payload and user headers.</summary>
    public required MessageResponse Message { get; init; }

    /// <summary>The offset of the message in its partition of the topic of <see cref="Origin" />.</summary>
    public required ulong CurrentOffset { get; init; }

    /// <summary>The partition of the message in the topic of <see cref="Origin" />.</summary>
    public required uint PartitionId { get; init; }

    /// <summary>The partition incarnation and owner of the read that delivered the message.</summary>
    public PartitionContext Context { get; init; }

    /// <summary>The position after the message, for <see cref="IggyGeoConsumer.CommitAsync" />.</summary>
    public required GeoCheckpoint Checkpoint { get; init; }
}

/// <summary>
///     The position after one message of an <see cref="IggyGeoConsumer" />, in the topic that handed it over.
/// </summary>
public sealed class GeoCheckpoint
{
    internal GeoCheckpoint(GeoOrigin origin, object log, Checkpoint checkpoint)
    {
        Origin = origin;
        Log = log;
        Checkpoint = checkpoint;
    }

    /// <summary>The origin of the topic of the position.</summary>
    public GeoOrigin Origin { get; }

    /// <summary>The position in the topic of <see cref="Origin" />.</summary>
    public Checkpoint Checkpoint { get; }

    /// <summary>
    ///     Keeps the checkpoint off the topics of another consumer, and off the new reader of a shadow topic that was
    ///     dropped and joined again. It does not keep that reader alive.
    /// </summary>
    internal object Log { get; }
}
