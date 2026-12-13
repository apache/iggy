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

using System.Text.Json.Serialization;
using Apache.Iggy.JsonConverters;

namespace Apache.Iggy.Contracts;

/// <summary>Cluster membership at the indicated revision and the reporting node's observations.</summary>
public sealed record ClusterMembers(
    [property: JsonConverter(typeof(HexUInt128Converter))] UInt128 ClusterId,
    ulong Revision, ClusterObservation Observation, ulong? ActiveOperation, Page<ClusterMember> Members);

/// <summary>View and configuration at the time the node answered, with a microsecond timestamp.</summary>
public sealed record ClusterObservation(uint MetadataView, ulong ConfigurationEpoch, byte Observer,
    ClusterObserverRole ObserverRole, ulong ServedAt);

/// <summary>A member slot, its committed role and the disk bound to it.</summary>
public sealed record ClusterMember(byte NodeId, ClusterNodeEndpoint Endpoint, string? Rack,
    ClusterMemberIntent Intent, ClusterCommittedRole CommittedRole,
    [property: JsonConverter(typeof(HexUInt128Converter))] UInt128 StorageIncarnation, MemberObservation Observation);

/// <summary>Advertised addresses. A zero port means the transport is disabled.</summary>
public sealed record ClusterNodeEndpoint(string Name, string Ip, ushort Tcp, ushort Quic, ushort Http,
    ushort Websocket, ushort Replica);

/// <summary>Peer health and age of the last answer in microseconds, if known.</summary>
public sealed record MemberObservation(ClusterReachability Reachability, bool Ready, ulong? AnswerAge);

/// <summary>A committed operation and the revision at which the request was answered.</summary>
public sealed record ClusterMutation(ulong OperationId, ulong Revision, byte NodeId, bool Existing);

/// <summary>Selects the active operation or an operation by its id or original request id.</summary>
public abstract record ClusterOperationSelector
{
    private ClusterOperationSelector() { }

    private sealed record ActiveSelector : ClusterOperationSelector;

    /// <summary>Selects the active operation.</summary>
    public static ClusterOperationSelector Active { get; } = new ActiveSelector();

    /// <summary>Selects a committed operation by id.</summary>
    public sealed record Operation(ulong Id) : ClusterOperationSelector;

    /// <summary>Selects the operation created by the original request.</summary>
    public sealed record Request(UInt128 Id) : ClusterOperationSelector;
}

/// <summary>Operation status, with microsecond timestamps and progress for one page of groups.</summary>
public sealed record ClusterOperation(ulong OperationId,
    [property: JsonConverter(typeof(HexUInt128Converter))] UInt128 RequestId,
    [property: JsonConverter(typeof(ClusterOperationKindConverter))] ClusterOperationKind Kind,
    ClusterOperationState State, ulong Revision, byte NodeId,
    ulong CreatedAt, ulong ExpiresAt, ulong UpdatedOp,
    [property: JsonConverter(typeof(HexUInt128Converter))] UInt128 BoundIncarnation,
    ClusterOperationBlocker Blocker, ClusterObservation Observation, ClusterPlacementStatus? Placement,
    ClusterMetadataTransition? Metadata, Page<ClusterGroupProgress> Groups,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] ClusterActivationStatus? Activation = null);

/// <summary>Placement progress, blockers and cancellation choices.</summary>
public sealed record ClusterPlacementStatus(ClusterPlacementPhase Phase, ulong OperationRevision,
    IReadOnlyList<byte> SubjectNodes, IReadOnlyList<byte> AwaitingVoters, ulong GroupsRemaining, uint MovesInFlight,
    ulong MovesStarted, ulong MovesCompleted, ulong MovesAbandoned, ulong LastProgressOp, ulong? BlockedGroup,
    byte? BlockedNode, IReadOnlyList<ClusterOperationChoice> Choices, bool Cancellable, ClusterNodeStop? Stop);

/// <summary>Removal identifies a retired disk. A maintenance assessment applies only to its observed revision.</summary>
public sealed record ClusterNodeStop(ClusterNodeStopKind Kind, byte NodeId,
    [property: JsonConverter(typeof(HexUInt128Converter)), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    UInt128? Incarnation = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] ulong? DecidedOp = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] bool? Safe = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] uint? Primaries = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] ulong? Revision = null);

/// <summary>Current and target voter sets for the metadata group.</summary>
public sealed record ClusterMetadataTransition(ClusterGroupMovePhase Phase, ulong TargetEpoch,
    IReadOnlyList<byte> SourceVoters, IReadOnlyList<byte> TargetVoters, byte PrimaryNode,
    IReadOnlyList<byte> StagedNodes, ulong CutOp, ulong ConfirmOp);

/// <summary>One group's observed frontier and age in microseconds.</summary>
public sealed record ClusterGroupProgress(ulong Namespace, ulong CreatedRevision, uint View, ulong Commit,
    ulong Age, bool Stale, ClusterGroupMovement? Movement,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] ClusterGroupActivation? Activation = null);

/// <summary>Handover state, witnesses and store dependencies for a partition group.</summary>
public sealed record ClusterGroupMovement(ClusterGroupMovePhase Phase, ulong OperationId, ulong TargetEpoch,
    IReadOnlyList<byte> TargetNodes, byte? PrimaryNode, ulong CutOp, ulong ConfirmOp, byte WitnessesNeeded,
    IReadOnlyList<byte> WitnessesPresent, IReadOnlyList<byte> MissingNodes, IReadOnlyList<byte> ReleasedNodes,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] ClusterStoreBlocker? StoreBlocker = null);

/// <summary>A store check that prevented a move and the node reporting it.</summary>
public sealed record ClusterStoreBlocker(byte Node, PartitionStoreBlocker Reason);

/// <summary>An unreadable segment's starting offset, or null when the store root is unverified.</summary>
[JsonConverter(typeof(PartitionStoreBlockerConverter))]
public sealed record PartitionStoreBlocker(ulong? StartOffset)
{
    /// <summary>The failed store check.</summary>
    public PartitionStoreBlockerKind Kind => StartOffset.HasValue
        ? PartitionStoreBlockerKind.UnreadableSegment
        : PartitionStoreBlockerKind.UnverifiedRoot;
}

/// <summary>Why a partition store blocked the move.</summary>
public enum PartitionStoreBlockerKind
{
    /// <summary>The store root could not be verified.</summary>
    UnverifiedRoot,
    /// <summary>A segment could not be read at the reported offset.</summary>
    UnreadableSegment
}

/// <summary>The activation barrier and whether this group has crossed it.</summary>
public sealed record ClusterGroupActivation(ulong BarrierOp, bool Crossed);

/// <summary>Release activation progress and the available history budget.</summary>
public sealed record ClusterActivationStatus(uint SourceLevel, uint TargetLevel, ulong GroupsTotal, ulong GroupsCrossed,
    ulong UsedEntries, ulong ReservedEntries, ulong RemainingEntries, ulong UsedBytes, ulong ReservedBytes,
    ulong RemainingBytes,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] ClusterActivationBlocker? Blocker = null);

/// <summary>A participant and disk still needed for activation.</summary>
public sealed record ClusterActivationBlocker(ClusterActivationBlockerReason Reason, ulong Namespace,
    ulong Incarnation, ulong ConfigurationEpoch, byte NodeId,
    [property: JsonConverter(typeof(HexUInt128Converter))] UInt128 StorageIncarnation);
