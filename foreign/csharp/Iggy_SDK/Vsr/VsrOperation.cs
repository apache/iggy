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

using Apache.Iggy.Contracts.Tcp;
using Apache.Iggy.Utils;

namespace Apache.Iggy.Vsr;

/// <summary>
///     Replicated operation discriminant, byte 176 of a request header and byte 208 of a reply header.
///     Mirrors <c>core/binary_protocol/src/consensus/operation.rs</c>; discriminants are wire-pinned.
/// </summary>
internal enum VsrOperation : byte
{
    Reserved = 0,
    Register = 1,
    NonReplicated = 2,
    Logout = 3,

    CreateTopicWithAssignments = 64,
    CreatePartitionsWithAssignments = 65,
    RemoveConsumerGroupMember = 66,
    CompleteConsumerGroupRevocation = 67,
    TruncatePartition = 68,
    FinalizeSession = 70,
    CompleteLifecycle = 71,
    UpdateStreamResolved = 72,
    UpdateTopicResolved = 73,
    UpdateUserResolved = 74,
    RewrapStreamKeys = 75,
    ShadowTopic = 76,
    ManageClusterResolved = 77,
    BindClusterNode = 78,
    ReportClusterTransition = 79,

    CreateStream = 128,
    // 129 was UpdateStream. Never reuse it.
    DeleteStream = 130,
    CreateTopic = 132,
    // 133 was UpdateTopic. Never reuse it.
    DeleteTopic = 134,
    CreatePartitions = 136,
    DeletePartitions = 137,
    DeleteSegments = 138,
    CreateConsumerGroup = 139,
    DeleteConsumerGroup = 140,
    CreateUser = 141,
    // 142 was UpdateUser. Never reuse it.
    DeleteUser = 143,
    ChangePassword = 144,
    UpdatePermissions = 145,
    CreatePersonalAccessToken = 146,
    DeletePersonalAccessToken = 147,
    JoinConsumerGroup = 148,
    LeaveConsumerGroup = 149,
    UpdateResource = 150,
    RetireGeoOrigin = 151,
    ManageCluster = 152,

    SendMessages = 160,
    StoreConsumerOffset = 161,
    DeleteConsumerOffset = 162,
    RetireSession = 166,
    InstallConsumerGroupOwner = 167,
    TransitionPartitionHistory = 168,
    RetireConsumerGroupOwners = 169,
    StateMachineCommand = 170,
    RollSegment = 171
}

internal static class VsrOperations
{
    private const byte InternalStart = (byte)VsrOperation.CreateTopicWithAssignments;
    private const byte MetadataStart = (byte)VsrOperation.CreateStream;

    /// <summary>
    ///     Non-replicated codes this build knows to leave no server-side state behind, so re-sending one after a
    ///     lost connection is indistinguishable from sending it once.
    /// </summary>
    private static readonly HashSet<int> NonReplicatedReadCodes =
    [
        CommandCodes.PING_CODE,
        CommandCodes.GET_STATS_CODE,
        CommandCodes.GET_SNAPSHOT_CODE,
        CommandCodes.GET_CLUSTER_METADATA_CODE,
        CommandCodes.GET_CLUSTER_IDENTITY_CODE,
        CommandCodes.GET_METADATA_CHANGES_CODE,
        CommandCodes.GET_ME_CODE,
        CommandCodes.GET_CLIENT_CODE,
        CommandCodes.GET_CLIENTS_CODE,
        CommandCodes.GET_USER_CODE,
        CommandCodes.GET_USERS_CODE,
        CommandCodes.GET_PERSONAL_ACCESS_TOKENS_CODE,
        CommandCodes.GET_CONSUMER_OFFSET_CODE,
        CommandCodes.GET_STREAM_CODE,
        CommandCodes.GET_STREAMS_CODE,
        CommandCodes.GET_TOPIC_CODE,
        CommandCodes.GET_TOPICS_CODE,
        CommandCodes.GET_PARTITIONS_CODE,
        CommandCodes.GET_CONSUMER_GROUP_CODE,
        CommandCodes.GET_CONSUMER_GROUPS_CODE,
        CommandCodes.SYNC_CONSUMER_GROUP_CODE,
        CommandCodes.GET_PARTITION_ROUTE_CODE,
        CommandCodes.GET_PARTITION_EPOCH_ROUTE_CODE,
        CommandCodes.GET_NODE_RACKS_CODE,
        CommandCodes.GET_CLUSTER_MEMBERS_CODE,
        CommandCodes.GET_CLUSTER_OPERATION_CODE,
    ];

    /// <summary>
    ///     Maps a legacy command code to the operation its request header carries. An unmapped code rides
    ///     <see cref="VsrOperation.NonReplicated" />: the command table is a protocol registry, not a
    ///     per-server capability list, so the server is the authority on codes this SDK build does not know.
    /// </summary>
    internal static VsrOperation ForCode(int code)
    {
        return code switch
        {
            CommandCodes.LOGIN_REGISTER_CODE or CommandCodes.LOGIN_REGISTER_WITH_PAT_CODE => VsrOperation.Register,

            // VSR replaces the legacy login codes with the register handshake. A legacy login code arriving here
            // means a caller bypassed the typed path, and sending it non-replicated would look like a working
            // login while no session is ever bound.
            CommandCodes.LOGIN_USER_CODE or CommandCodes.LOGIN_WITH_PERSONAL_ACCESS_TOKEN_CODE =>
                throw VsrError.Exception(VsrError.INVALID_COMMAND,
                    $"Command {code} cannot be sent as a consensus request."),
            CommandCodes.LOGOUT_USER_CODE => VsrOperation.Logout,
            CommandCodes.CREATE_USER_CODE => VsrOperation.CreateUser,
            CommandCodes.DELETE_USER_CODE => VsrOperation.DeleteUser,
            CommandCodes.UPDATE_PERMISSIONS_CODE => VsrOperation.UpdatePermissions,
            CommandCodes.CHANGE_PASSWORD_CODE => VsrOperation.ChangePassword,
            CommandCodes.CREATE_PERSONAL_ACCESS_TOKEN_CODE => VsrOperation.CreatePersonalAccessToken,
            CommandCodes.DELETE_PERSONAL_ACCESS_TOKEN_CODE => VsrOperation.DeletePersonalAccessToken,
            CommandCodes.SEND_MESSAGES_CODE => VsrOperation.SendMessages,
            CommandCodes.STORE_CONSUMER_OFFSET_CODE => VsrOperation.StoreConsumerOffset,
            CommandCodes.DELETE_CONSUMER_OFFSET_CODE => VsrOperation.DeleteConsumerOffset,
            CommandCodes.CREATE_STREAM_CODE => VsrOperation.CreateStream,
            CommandCodes.DELETE_STREAM_CODE => VsrOperation.DeleteStream,
            CommandCodes.CREATE_TOPIC_CODE => VsrOperation.CreateTopic,
            CommandCodes.DELETE_TOPIC_CODE => VsrOperation.DeleteTopic,
            CommandCodes.UPDATE_RESOURCE_CODE => VsrOperation.UpdateResource,
            CommandCodes.RETIRE_GEO_ORIGIN_CODE => VsrOperation.RetireGeoOrigin,
            CommandCodes.MANAGE_CLUSTER_CODE => VsrOperation.ManageCluster,
            CommandCodes.CREATE_PARTITIONS_CODE => VsrOperation.CreatePartitions,
            CommandCodes.DELETE_PARTITIONS_CODE => VsrOperation.DeletePartitions,
            CommandCodes.DELETE_SEGMENTS_CODE => VsrOperation.DeleteSegments,
            CommandCodes.CREATE_CONSUMER_GROUP_CODE => VsrOperation.CreateConsumerGroup,
            CommandCodes.DELETE_CONSUMER_GROUP_CODE => VsrOperation.DeleteConsumerGroup,
            CommandCodes.JOIN_CONSUMER_GROUP_CODE => VsrOperation.JoinConsumerGroup,
            CommandCodes.LEAVE_CONSUMER_GROUP_CODE => VsrOperation.LeaveConsumerGroup,
            _ => VsrOperation.NonReplicated
        };
    }

    /// <summary>
    ///     Whether losing the connection mid-request leaves nothing for the server to deduplicate, so the request
    ///     can be re-issued on a fresh session by the reconnect path instead of failing the caller.
    /// </summary>
    internal static bool IsReplaySafeRead(int code, ReadOnlySpan<byte> body)
    {
        var operation = ForCode(code);

        if (operation != VsrOperation.NonReplicated)
        {
            return false;
        }

        // A poll that auto-commits moves the consumer offset server-side, so a reply lost after the commit
        // would make the replay start past a batch the caller never saw. auto_commit is the last byte of a
        // PollMessages body, which a deferred poll extends.
        if (code is CommandCodes.POLL_MESSAGES_CODE or CommandCodes.POLL_MESSAGES_DEFERRED_CODE)
        {
            var tail = code == CommandCodes.POLL_MESSAGES_DEFERRED_CODE ? TcpContracts.DEFERRED_POLL_TAIL_SIZE : 0;
            return body.Length > tail && body[^(tail + 1)] == 0;
        }

        if (code == CommandCodes.FETCH_MESSAGES_CODE)
        {
            return !TcpContracts.FetchAutoCommits(body);
        }

        // Everything else non-replicated is replay-safe only if this build knows it to be a read. An unmapped
        // code also lands on NonReplicated, and re-sending one the server implements as a mutation would apply
        // it twice with nothing to deduplicate against.
        return NonReplicatedReadCodes.Contains(code);
    }

    /// <summary>
    ///     Whether the byte is a declared discriminant. Replies carry a server-controlled operation byte, so
    ///     an undeclared value, a retired one included, is rejected rather than classified by range.
    /// </summary>
    internal static bool IsKnown(byte value)
    {
        return Enum.IsDefined((VsrOperation)value);
    }

    /// <summary>
    ///     The operation a request carried before prepare rewrote it, mirroring <c>Operation::request_operation</c>.
    ///     A committed reply names the rewritten operation, so a reply correlates with its request through this.
    /// </summary>
    internal static VsrOperation RequestOperation(this VsrOperation operation)
    {
        return operation switch
        {
            VsrOperation.CreateTopicWithAssignments => VsrOperation.CreateTopic,
            VsrOperation.CreatePartitionsWithAssignments => VsrOperation.CreatePartitions,
            VsrOperation.UpdateStreamResolved or VsrOperation.UpdateTopicResolved or VsrOperation.UpdateUserResolved =>
                VsrOperation.UpdateResource,
            VsrOperation.TruncatePartition => VsrOperation.DeleteSegments,
            VsrOperation.ManageClusterResolved => VsrOperation.ManageCluster,
            _ => operation
        };
    }

    /// <summary>Replica / journal only; never emitted by a client.</summary>
    internal static bool IsInternal(this VsrOperation operation)
    {
        return ((byte)operation >= InternalStart && (byte)operation < MetadataStart)
            || operation is VsrOperation.RetireSession or VsrOperation.InstallConsumerGroupOwner or VsrOperation.TransitionPartitionHistory or VsrOperation.RetireConsumerGroupOwners
                or VsrOperation.StateMachineCommand
                or VsrOperation.RollSegment;
    }

    /// <summary>
    ///     Control-plane operations handled by shard 0. Enumerated member by member, mirroring
    ///     <c>Operation::is_metadata</c>, rather than tested as a numeric range: the metadata block runs to 159
    ///     but a range ending at the last declared member would silently exclude the next operation added
    ///     upstream. That operation would then also read as not result-framed, and a committed rejection in its
    ///     reply would decode as a successful payload.
    /// </summary>
    internal static bool IsMetadata(this VsrOperation operation)
    {
        return (operation.IsInternal() && (byte)operation < (byte)VsrOperation.SendMessages)
            || operation is VsrOperation.CreateStream
            or VsrOperation.DeleteStream
            or VsrOperation.CreateTopic
            or VsrOperation.DeleteTopic
            or VsrOperation.CreatePartitions
            or VsrOperation.DeletePartitions
            or VsrOperation.CreateConsumerGroup
            or VsrOperation.DeleteConsumerGroup
            or VsrOperation.CreateUser
            or VsrOperation.DeleteUser
            or VsrOperation.ChangePassword
            or VsrOperation.UpdatePermissions
            or VsrOperation.CreatePersonalAccessToken
            or VsrOperation.DeletePersonalAccessToken
            or VsrOperation.JoinConsumerGroup
            or VsrOperation.LeaveConsumerGroup
            or VsrOperation.UpdateResource
            or VsrOperation.RetireGeoOrigin
            or VsrOperation.ManageCluster;
    }

    /// <summary>
    ///     Whether a reply for this operation leads its body with the committed result section. Metadata ops
    ///     always do; on the partition plane only the consumer-offset ops do. Register is result-framed only
    ///     when its body is non-empty, which is why that case stays in <see cref="VsrReplyDecoder" />.
    /// </summary>
    internal static bool IsResultFramed(this VsrOperation operation)
    {
        return operation.IsMetadata() || operation is VsrOperation.StoreConsumerOffset
            or VsrOperation.DeleteConsumerOffset;
    }
}
