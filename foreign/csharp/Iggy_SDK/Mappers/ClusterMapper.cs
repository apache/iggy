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
using System.Text;
using Apache.Iggy.Contracts;
using Apache.Iggy.Exceptions;
using Apache.Iggy.Vsr;

namespace Apache.Iggy.Mappers;

internal ref struct ClusterMapper(ReadOnlySpan<byte> payload)
{
    private static readonly UTF8Encoding Utf8 = new(false, true);
    private ReadOnlySpan<byte> _remaining = payload;

    internal static ClusterMutation Mutation(ReadOnlySpan<byte> payload)
    {
        var reader = new ClusterMapper(payload);
        var mutation = new ClusterMutation(reader.U64(), reader.U64(), reader.Node(), reader.Flag());
        Check(reader._remaining.IsEmpty);
        return mutation;
    }

    internal static ClusterMembers Members(ReadOnlySpan<byte> payload)
    {
        var reader = new ClusterMapper(payload);
        var id = reader.U128();
        var revision = reader.U64();
        var observation = reader.Observation();
        var active = reader.U64();
        var members = BinaryMapper.MapPage<ClusterMember>(reader._remaining, static (bytes, position) =>
        {
            var item = new ClusterMapper(bytes[position..]);
            var member = item.Member();
            return (member, bytes.Length - position - item._remaining.Length);
        });
        return new ClusterMembers(id, revision, observation, active == 0 ? null : active, members);
    }

    internal static ClusterOperation Operation(ReadOnlySpan<byte> payload, uint protocol)
    {
        var reader = new ClusterMapper(payload);
        var version = protocol & ~LoginRegister.ROUTES_BY_EPOCH;
        var extended = version >= LoginRegister.PLACEMENT_STATUS_PROTOCOL;
        var id = reader.U64();
        var request = reader.U128();
        Check(request != 0);
        var kind = reader.Code<ClusterOperationKind>();
        Check(kind != ClusterOperationKind.Unknown);
        var state = reader.Code<ClusterOperationState>();
        var revision = reader.U64();
        var node = reader.Node();
        var created = reader.U64();
        var expires = reader.U64();
        var updated = reader.U64();
        var disk = reader.U128();
        var blocker = reader.Code<ClusterOperationBlocker>();
        var observation = reader.Observation();
        Check(extended || kind == ClusterOperationKind.Admission && state <= ClusterOperationState.Expired
            && blocker <= ClusterOperationBlocker.Expired);
        var activating = kind == ClusterOperationKind.ReleaseActivation;
        Check(!activating || version >= LoginRegister.PROTOCOL_VERSION);
        var placement = extended && reader.Flag() ? reader.Placement() : null;
        var metadata = extended && reader.Flag() ? reader.Metadata() : null;
        var activation = activating ? reader.Activation() : null;
        var groups = BinaryMapper.MapPage<ClusterGroupProgress>(reader._remaining, (bytes, position) =>
        {
            var item = new ClusterMapper(bytes[position..]);
            var group = item.Group(extended, activating);
            return (group, bytes.Length - position - item._remaining.Length);
        });
        return new ClusterOperation(id, request, kind, state, revision, node, created, expires, updated, disk,
            blocker, observation, placement, metadata, groups, activation);
    }

    private ClusterMember Member()
    {
        var node = Node();
        var endpoint = new ClusterNodeEndpoint(Name(), Name(), U16(), U16(), U16(), U16(), U16());
        var rack = OptionalName();
        var intent = Code<ClusterMemberIntent>();
        var role = Code<ClusterCommittedRole>();
        var disk = U128();
        var reachability = Code<ClusterReachability>();
        var ready = Flag();
        var age = U64();
        return new ClusterMember(node, endpoint, rack, intent, role, disk,
            new MemberObservation(reachability, ready, age == ulong.MaxValue ? null : age));
    }

    private ClusterObservation Observation() => new(U32(), U64(), Node(), Code<ClusterObserverRole>(), U64());

    private ClusterPlacementStatus Placement()
    {
        var phase = Code<ClusterPlacementPhase>();
        var revision = U64();
        var subjects = Nodes();
        var awaiting = Nodes();
        var remaining = U64();
        var inFlight = U32();
        var started = U64();
        var completed = U64();
        var abandoned = U64();
        var progress = U64();
        var blocked = Flag();
        var group = U64();
        var node = OptionalNode();
        var choices = U8();
        Check(choices <= 15);
        var options = Enum.GetValues<ClusterOperationChoice>().Where(choice => (choices & (byte)choice) != 0).ToArray();
        return new ClusterPlacementStatus(phase, revision, subjects, awaiting, remaining, inFlight, started,
            completed, abandoned, progress, blocked ? group : null, node, options, Flag(), Stop());
    }

    private ClusterNodeStop? Stop()
    {
        var kind = U8();
        var node = OptionalNode();
        var safe = Flag();
        var disk = U128();
        var primaries = U32();
        var decided = U64();
        if (kind == 0)
        {
            return null;
        }
        var verdict = Defined<ClusterNodeStopKind>(kind);
        var id = node ?? throw Malformed();
        return verdict == ClusterNodeStopKind.Removed
            ? new ClusterNodeStop(verdict, id, disk, decided)
            : new ClusterNodeStop(verdict, id, Safe: safe, Primaries: primaries, Revision: decided);
    }

    private ClusterMetadataTransition Metadata() =>
        new(Code<ClusterGroupMovePhase>(), U64(), Nodes(), Nodes(), Node(), Nodes(), U64(), U64());

    private ClusterActivationStatus Activation()
    {
        var status = new ClusterActivationStatus(U32(), U32(), U64(), U64(), U64(), U64(), U64(), U64(), U64(),
            U64(), Flag() ? new ClusterActivationBlocker(Code<ClusterActivationBlockerReason>(), U64(), U64(),
                U64(), Node(), U128()) : null);
        Check(status.SourceLevel != 0 && status.SourceLevel < status.TargetLevel && status.GroupsTotal != 0
            && status.GroupsCrossed <= status.GroupsTotal
            && (status.Blocker is null || status.Blocker.StorageIncarnation != 0 && status.GroupsCrossed < status.GroupsTotal));
        return status;
    }

    private ClusterGroupProgress Group(bool extended, bool activating)
    {
        var group = new ClusterGroupProgress(U64(), U64(), U32(), U64(), U64(), Flag(), extended ? Movement() : null,
            activating ? new ClusterGroupActivation(U64(), Flag()) : null);
        Check(group.Activation is not { Crossed: true, BarrierOp: 0 });
        return group;
    }

    private ClusterGroupMovement? Movement()
    {
        var phase = U8();
        var operation = U64();
        var epoch = U64();
        var target = Nodes();
        var primary = OptionalNode();
        var cut = U64();
        var confirm = U64();
        var needed = U8();
        var witnesses = Nodes();
        var missing = Nodes();
        var released = Nodes();
        var node = OptionalNode();
        var reason = U8();
        var offset = U64();
        ClusterStoreBlocker? blocker = (node, reason, offset) switch
        {
            (null, 0, 0) => null,
            ({ } id, 1, 0) => new ClusterStoreBlocker(id, new PartitionStoreBlocker(null)),
            ({ } id, 2, _) => new ClusterStoreBlocker(id, new PartitionStoreBlocker(offset)),
            _ => throw Malformed()
        };
        return phase == 0 ? null : new ClusterGroupMovement(Defined<ClusterGroupMovePhase>(phase), operation,
            epoch, target, primary, cut, confirm, needed, witnesses, missing, released, blocker);
    }

    private string Name() => OptionalName() ?? throw Malformed();

    private string? OptionalName()
    {
        var length = U8();
        try
        {
            return length == 0 ? null : Utf8.GetString(Take(length));
        }
        catch (DecoderFallbackException)
        {
            throw Malformed();
        }
    }

    private byte[] Nodes()
    {
        var mask = U32();
        var nodes = new byte[System.Numerics.BitOperations.PopCount(mask)];
        for (var index = 0; index < nodes.Length; index++)
        {
            nodes[index] = (byte)System.Numerics.BitOperations.TrailingZeroCount(mask);
            mask &= mask - 1;
        }
        return nodes;
    }

    private byte Node() => OptionalNode() ?? throw Malformed();

    private byte? OptionalNode() => U8() switch
    {
        byte.MaxValue => null,
        var node when node < 32 => node,
        _ => throw Malformed()
    };

    private bool Flag() => U8() switch
    {
        0 => false,
        1 => true,
        _ => throw Malformed()
    };

    private T Code<T>() where T : struct, Enum => Defined<T>(U8());

    private static T Defined<T>(byte code) where T : struct, Enum =>
        Enum.IsDefined(typeof(T), code) ? (T)Enum.ToObject(typeof(T), code) : throw Malformed();

    private byte U8() => Take(1)[0];
    private ushort U16() => BinaryPrimitives.ReadUInt16LittleEndian(Take(2));
    private uint U32() => BinaryPrimitives.ReadUInt32LittleEndian(Take(4));
    private ulong U64() => BinaryPrimitives.ReadUInt64LittleEndian(Take(8));
    private UInt128 U128() => BinaryPrimitives.ReadUInt128LittleEndian(Take(16));

    private ReadOnlySpan<byte> Take(int length)
    {
        Check(_remaining.Length >= length);
        var bytes = _remaining[..length];
        _remaining = _remaining[length..];
        return bytes;
    }

    private static void Check(bool condition)
    {
        if (!condition)
        {
            throw Malformed();
        }
    }

    private static MalformedResponseException Malformed() => new("Malformed cluster response.");
}
