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

using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text.Json.Serialization;
using Apache.Iggy.JsonConverters;

namespace Apache.Iggy.Contracts;

/// <summary>A retry retains both its request id and the revision on which the operation was based.</summary>
public abstract record ClusterRequest(
    [property: JsonConverter(typeof(HexUInt128Converter))] UInt128 RequestId, ulong ExpectedRevision)
{
    /// <summary>Generates a nonzero request id for one logical cluster mutation.</summary>
    public static UInt128 NewRequestId()
    {
        Span<byte> bytes = stackalloc byte[16];
        UInt128 id;
        do
        {
            RandomNumberGenerator.Fill(bytes);
            id = BinaryPrimitives.ReadUInt128LittleEndian(bytes);
        } while (id == 0);
        return id;
    }
}

/// <summary>Admit a learner with a cluster-bound grant verifier and a microsecond expiry.</summary>
public sealed record AdmitClusterNode(UInt128 RequestId, ulong ExpectedRevision,
    byte? RequestedSlot, ClusterNodeEndpoint Endpoint, string? Rack, string GrantVerifier, ulong ExpiresAt) : ClusterRequest(RequestId, ExpectedRevision)
{
    /// <inheritdoc />
    public override string ToString() => $"AdmitClusterNode {{ RequestId = {RequestId:x32}, ExpectedRevision = {ExpectedRevision} }}";
}

/// <summary>Cancel a cluster operation while its current phase permits cancellation.</summary>
public sealed record CancelClusterAdmission(UInt128 RequestId, ulong ExpectedRevision,
    [property: JsonIgnore] ulong OperationId) : ClusterRequest(RequestId, ExpectedRevision);

/// <summary>Move a partition to an ordered voter set.</summary>
public sealed record MoveClusterPartition(UInt128 RequestId, ulong ExpectedRevision,
    uint StreamId, uint TopicId, uint PartitionId, IReadOnlyList<byte> TargetNodes, byte PrimaryNode) : ClusterRequest(RequestId, ExpectedRevision);

/// <summary>Move partition copies off a node.</summary>
public sealed record EvacuateClusterNode(UInt128 RequestId, ulong ExpectedRevision,
    byte NodeId) : ClusterRequest(RequestId, ExpectedRevision);

/// <summary>Redistribute copies among the selected nodes.</summary>
public sealed record RedistributeClusterNodes(UInt128 RequestId, ulong ExpectedRevision,
    IReadOnlyList<byte> NodeIds) : ClusterRequest(RequestId, ExpectedRevision);

/// <summary>Replace a node with a spare.</summary>
public sealed record ReplaceClusterNode(UInt128 RequestId, ulong ExpectedRevision,
    byte NodeId, byte SpareNodeId) : ClusterRequest(RequestId, ExpectedRevision);

/// <summary>Open a maintenance window for a node.</summary>
public sealed record MaintainClusterNode(UInt128 RequestId, ulong ExpectedRevision,
    byte NodeId) : ClusterRequest(RequestId, ExpectedRevision);

/// <summary>Promote bound learners to metadata voters in the given order.</summary>
public sealed record PromoteMetadataVoters(UInt128 RequestId, ulong ExpectedRevision,
    IReadOnlyList<byte> Nodes, byte PrimaryNode) : ClusterRequest(RequestId, ExpectedRevision);

/// <summary>Remove a metadata voter and choose the target primary.</summary>
public sealed record RemoveMetadataVoter(UInt128 RequestId, ulong ExpectedRevision,
    byte Node, byte PrimaryNode) : ClusterRequest(RequestId, ExpectedRevision);

/// <summary>Start activation of the target behavior level.</summary>
public sealed record ActivateRelease(UInt128 RequestId, ulong ExpectedRevision,
    uint SourceLevel, uint TargetLevel) : ClusterRequest(RequestId, ExpectedRevision);
