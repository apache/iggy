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
using Apache.Iggy.Utils;

namespace Apache.Iggy.Contracts.Tcp;

internal static class ClusterContracts
{
    internal static byte[] GetMembers(PageQuery query)
    {
        query.Validate();
        return TcpContracts.GetPage(new NamedPageQuery { Page = query });
    }

    internal static byte[] GetOperation(ClusterOperationSelector selector, PageQuery query)
    {
        ArgumentNullException.ThrowIfNull(selector);
        var page = GetMembers(query);
        switch (selector)
        {
            case ClusterOperationSelector.Operation operation:
                var operationQuery = new byte[9 + page.Length];
                operationQuery[0] = 1;
                BinaryPrimitives.WriteUInt64LittleEndian(operationQuery.AsSpan(1), operation.Id);
                page.CopyTo(operationQuery, 9);
                return operationQuery;
            case ClusterOperationSelector.Request request:
                var requestQuery = new byte[17 + page.Length];
                requestQuery[0] = 2;
                BinaryPrimitives.WriteUInt128LittleEndian(requestQuery.AsSpan(1), ValidateRequestId(request.Id));
                page.CopyTo(requestQuery, 17);
                return requestQuery;
            default:
                return [0, .. page];
        }
    }

    internal static UInt128 ValidateRequestId(UInt128 id) =>
        id == 0 ? throw new ArgumentOutOfRangeException(nameof(id), "A request id must be nonzero.") : id;

    internal static void Validate(ClusterRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        ValidateRequestId(request.RequestId);
        switch (request)
        {
            case AdmitClusterNode admit:
                if (admit.RequestedSlot is { } slot)
                {
                    Node(slot);
                }
                ArgumentNullException.ThrowIfNull(admit.Endpoint);
                WireName.ByteCount(admit.Endpoint.Name, nameof(admit.Endpoint.Name));
                WireName.ByteCount(admit.Endpoint.Ip, nameof(admit.Endpoint.Ip));
                if (admit.Rack is not null)
                {
                    WireName.ByteCount(admit.Rack, nameof(admit.Rack));
                }
                if (admit.GrantVerifier is not { Length: 64 } || !admit.GrantVerifier.All(char.IsAsciiHexDigit))
                {
                    throw new ArgumentException("A join grant verifier requires 64 hex digits.", nameof(request));
                }
                break;
            case MoveClusterPartition move:
                Nodes(move.TargetNodes);
                Node(move.PrimaryNode);
                break;
            case EvacuateClusterNode evacuate:
                Node(evacuate.NodeId);
                break;
            case RedistributeClusterNodes redistribute:
                Nodes(redistribute.NodeIds);
                break;
            case ReplaceClusterNode replace:
                Node(replace.NodeId);
                Node(replace.SpareNodeId);
                break;
            case MaintainClusterNode maintain:
                Node(maintain.NodeId);
                break;
            case PromoteMetadataVoters promote:
                Nodes(promote.Nodes);
                Node(promote.PrimaryNode);
                break;
            case RemoveMetadataVoter remove:
                Node(remove.Node);
                Node(remove.PrimaryNode);
                break;
        }

        static void Node(byte node)
        {
            if (node >= 32)
            {
                throw new ArgumentOutOfRangeException(nameof(node), "A node id must be between 0 and 31.");
            }
        }

        static void Nodes(IReadOnlyList<byte> nodes)
        {
            ArgumentNullException.ThrowIfNull(nodes);
            if (nodes.Count is 0 or > 32)
            {
                throw new ArgumentOutOfRangeException(nameof(nodes), "A list must name 1 to 32 nodes.");
            }
            foreach (var node in nodes)
            {
                Node(node);
            }
        }
    }

    internal static byte[] Manage(ClusterRequest request)
    {
        Validate(request);
        using var buffer = new MemoryStream();
        using var writer = new BinaryWriter(buffer, Encoding.UTF8, leaveOpen: true);
        Span<byte> id = stackalloc byte[16];
        BinaryPrimitives.WriteUInt128LittleEndian(id, request.RequestId);
        writer.Write(id);
        writer.Write(request.ExpectedRevision);
        switch (request)
        {
            case AdmitClusterNode admit:
                writer.Write((byte)1);
                writer.Write(admit.RequestedSlot ?? byte.MaxValue);
                Name(admit.Endpoint.Name);
                Name(admit.Endpoint.Ip);
                writer.Write(admit.Endpoint.Tcp);
                writer.Write(admit.Endpoint.Quic);
                writer.Write(admit.Endpoint.Http);
                writer.Write(admit.Endpoint.Websocket);
                writer.Write(admit.Endpoint.Replica);
                Name(admit.Rack ?? string.Empty);
                writer.Write(Convert.FromHexString(admit.GrantVerifier));
                writer.Write(admit.ExpiresAt);
                break;
            case CancelClusterOperation cancel:
                writer.Write((byte)2);
                writer.Write(cancel.OperationId);
                break;
            case MoveClusterPartition move:
                writer.Write((byte)3);
                writer.Write(move.StreamId);
                writer.Write(move.TopicId);
                writer.Write(move.PartitionId);
                Nodes(move.TargetNodes);
                writer.Write(move.PrimaryNode);
                break;
            case EvacuateClusterNode evacuate:
                writer.Write((byte)8);
                writer.Write(evacuate.NodeId);
                break;
            case RedistributeClusterNodes redistribute:
                writer.Write((byte)9);
                Nodes(redistribute.NodeIds);
                break;
            case ReplaceClusterNode replace:
                writer.Write((byte)10);
                writer.Write(replace.NodeId);
                writer.Write(replace.SpareNodeId);
                break;
            case MaintainClusterNode maintain:
                writer.Write((byte)11);
                writer.Write(maintain.NodeId);
                break;
            case PromoteMetadataVoters promote:
                writer.Write((byte)16);
                Nodes(promote.Nodes);
                writer.Write(promote.PrimaryNode);
                break;
            case RemoveMetadataVoter remove:
                writer.Write((byte)17);
                writer.Write(remove.Node);
                writer.Write(remove.PrimaryNode);
                break;
            case ActivateRelease activation:
                writer.Write((byte)18);
                writer.Write(activation.SourceLevel);
                writer.Write(activation.TargetLevel);
                break;
            default:
                throw new ArgumentException("Unknown cluster request.", nameof(request));
        }
        return buffer.ToArray();

        void Name(string name)
        {
            var bytes = Encoding.UTF8.GetBytes(name);
            writer.Write(checked((byte)bytes.Length));
            writer.Write(bytes);
        }

        void Nodes(IReadOnlyList<byte> nodes)
        {
            writer.Write(checked((byte)nodes.Count));
            foreach (var node in nodes)
            {
                writer.Write(node);
            }
        }
    }
}
