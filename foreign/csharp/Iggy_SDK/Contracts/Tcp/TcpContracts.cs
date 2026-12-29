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

using System.Buffers;
using System.Buffers.Binary;
using System.IO.Hashing;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using Apache.Iggy.Contracts.Auth;
using Apache.Iggy.Encryption;
using Apache.Iggy.Enums;
using Apache.Iggy.Extensions;
using Apache.Iggy.Headers;
using Apache.Iggy.Kinds;
using Apache.Iggy.Messages;
using Apache.Iggy.Utils;
using Apache.Iggy.Vsr;
using Partitioning = Apache.Iggy.Kinds.Partitioning;

namespace Apache.Iggy.Contracts.Tcp;

internal static class TcpContracts
{

    /// <summary>Frames wider than this are built on the heap instead of the stack.</summary>
    private const int MaxStackAllocBytes = 1024;

    /// <summary>Offset mutations always request quorum acknowledgement.</summary>
    private const byte AckQuorum = 1;

    /// <summary>The order, descending, limit, cursor length and name length fields of a page block.</summary>
    private const int PAGE_BLOCK_FIXED_SIZE = 1 + 1 + 4 + 1 + 1;

    /// <summary>The bytes a deferred poll (code 106) appends to the body of code 100.</summary>
    internal const int DEFERRED_POLL_TAIL_SIZE = sizeof(ulong) + sizeof(uint) + sizeof(uint) + sizeof(ulong);

    /// <summary>The most partitions one fetch names.</summary>
    internal const int MAX_PARTITIONS_PER_REQUEST = 1000;

    /// <summary>
    ///     The largest record of one message in a read reply: the batch header, the message header, the largest
    ///     payload and the largest user headers. A read returns a first record up to this size even above its byte
    ///     limit, so a reply frame limit below <see cref="MAX_RECORD_REPLY_SIZE" /> cannot read every message.
    /// </summary>
    internal const int MAX_RECORD_SIZE = BatchWireFormat.BATCH_HEADER_SIZE + BatchWireFormat.FRAME_HEADER_SIZE
                                         + 64_000_000 + 100_000;

    /// <summary>The largest reply frame of a read of one such record: the frame header, the largest fetch table and the record.</summary>
    internal const int MAX_RECORD_REPLY_SIZE = VsrHeader.HEADER_SIZE + FetchedMessages.SECTIONS_COUNT_SIZE
                                               + MAX_PARTITIONS_PER_REQUEST * FetchedMessages.SECTION_HEADER_SIZE
                                               + MAX_RECORD_SIZE;

    /// <summary>The wait and the request timeout that follow the fetch topic.</summary>
    private const int WaitBudgetSize = sizeof(ulong) + sizeof(ulong);

    private const int ConsumerKindSize = 1;
    private const int IdentifierPrefixSize = 2;
    private const int PollingStrategySize = 1 + sizeof(ulong);
    private const int PartitionStrategySize = sizeof(uint) + PollingStrategySize;

    private const int FetchMinCountOffset = WaitBudgetSize;
    private const int FetchCountOffset = FetchMinCountOffset + sizeof(uint);
    private const int FetchMaxBytesOffset = FetchCountOffset + sizeof(uint);
    private const int FetchAutoCommitOffset = FetchMaxBytesOffset + sizeof(uint);
    private const int FetchTargetsCountOffset = FetchAutoCommitOffset + 1;

    /// <summary>
    ///     What a fetch (code 109) carries between its topic and its targets: the wait, the request timeout, the
    ///     minimum count, the count, the byte limit, the commit flag and the target count.
    /// </summary>
    private const int FetchFieldsSize = FetchTargetsCountOffset + sizeof(uint);

    /// <summary>
    ///     A fetch target: the partition id, the strategy, its own byte limit, then its fence, the incarnation and
    ///     the owner generation that a poll carries in its request header.
    /// </summary>
    private const int FetchTargetSize = PartitionStrategySize + sizeof(uint) + sizeof(ulong) + sizeof(ulong);

    private const int FetchTargetStrategyOffset = sizeof(uint);
    private const int FetchTargetMaxBytesOffset = PartitionStrategySize;
    private const int FetchTargetFenceOffset = FetchTargetMaxBytesOffset + sizeof(uint);

    internal static byte[] LoginWithPersonalAccessToken(string token)
    {
        var tokenLength = WireName.ByteCount(token, nameof(token));
        Span<byte> bytes = stackalloc byte[5 + tokenLength];
        bytes[0] = (byte)tokenLength;
        Encoding.UTF8.GetBytes(token, bytes[1..(1 + tokenLength)]);
        return bytes.ToArray();
    }

    internal static byte[] RetireGeoOrigin(string origin)
    {
        var originLength = WireName.ByteCount(origin, nameof(origin));
        var bytes = new byte[1 + originLength];
        bytes[0] = (byte)originLength;
        Encoding.UTF8.GetBytes(origin, bytes.AsSpan(1));
        return bytes;
    }

    internal static byte[] DeletePersonalRequestToken(string name)
    {
        var nameLength = WireName.ByteCount(name, nameof(name));
        Span<byte> bytes = stackalloc byte[5 + nameLength];
        bytes[0] = (byte)nameLength;
        Encoding.UTF8.GetBytes(name, bytes[1..(1 + nameLength)]);
        return bytes.ToArray();
    }

    internal static byte[] CreatePersonalAccessToken(string name, ulong? expiry)
    {
        var nameLength = WireName.ByteCount(name, nameof(name));
        Span<byte> bytes = stackalloc byte[1 + nameLength + 8];
        bytes[0] = (byte)nameLength;
        Encoding.UTF8.GetBytes(name, bytes[1..(1 + nameLength)]);
        BinaryPrimitives.WriteUInt64LittleEndian(bytes[(1 + nameLength)..], expiry ?? 0);
        return bytes.ToArray();
    }

    internal static byte[] GetClient(uint clientId)
    {
        var bytes = new byte[4];
        BinaryPrimitives.WriteUInt32LittleEndian(bytes, clientId);
        return bytes;
    }

    internal static byte[] GetUser(Identifier userId)
    {
        Span<byte> bytes = stackalloc byte[userId.Length + 2];
        bytes.WriteBytesFromIdentifier(userId);
        return bytes.ToArray();
    }

    internal static byte[] DeleteUser(Identifier userId)
    {
        Span<byte> bytes = stackalloc byte[userId.Length + 2];
        bytes.WriteBytesFromIdentifier(userId);
        return bytes.ToArray();
    }

    internal static byte[] LoginUser(string userName, string password, string? version, string? context)
    {
        var bytes = new List<byte>();

        bytes.Add((byte)WireName.ByteCount(userName, nameof(userName)));
        bytes.AddRange(Encoding.UTF8.GetBytes(userName));

        bytes.Add((byte)WireName.ByteCount(password, nameof(password)));
        bytes.AddRange(Encoding.UTF8.GetBytes(password));

        if (!string.IsNullOrEmpty(version))
        {
            var versionBytes = Encoding.UTF8.GetBytes(version);
            bytes.AddRange(BitConverter.GetBytes(versionBytes.Length));
            bytes.AddRange(versionBytes);
        }
        else
        {
            bytes.AddRange(BitConverter.GetBytes(0));
        }

        if (!string.IsNullOrEmpty(context))
        {
            var contextBytes = Encoding.UTF8.GetBytes(context);
            bytes.AddRange(BitConverter.GetBytes(contextBytes.Length));
            bytes.AddRange(contextBytes);
        }
        else
        {
            bytes.AddRange(BitConverter.GetBytes(0));
        }

        return bytes.ToArray();
    }

    internal static byte[] ChangePassword(Identifier userId, string currentPassword, string newPassword)
    {
        CredentialBounds.ValidatePassword(currentPassword);
        CredentialBounds.ValidatePassword(newPassword);
        var currentPasswordLength = Encoding.UTF8.GetByteCount(currentPassword);
        var newPasswordLength = Encoding.UTF8.GetByteCount(newPassword);
        var length = userId.Length + 2 + currentPasswordLength + newPasswordLength + 2;
        Span<byte> bytes = stackalloc byte[length];

        bytes.WriteBytesFromIdentifier(userId);
        var position = userId.Length + 2;
        bytes[position] = (byte)currentPasswordLength;
        position += 1;
        Encoding.UTF8.GetBytes(currentPassword, bytes[position..(position + currentPasswordLength)]);
        position += currentPasswordLength;
        bytes[position] = (byte)newPasswordLength;
        position += 1;
        Encoding.UTF8.GetBytes(newPassword, bytes[position..(position + newPasswordLength)]);
        return bytes.ToArray();
    }

    internal static byte[] UpdatePermissions(Identifier userId, Permissions? permissions)
    {
        var permissionsBytes = permissions is not null ? GetBytesFromPermissions(permissions) : [];
        var bytes = new byte[userId.Length + 2 + 1 + (permissions is not null ? 4 + permissionsBytes.Length : 0)];
        bytes.AsSpan().WriteBytesFromIdentifier(userId);
        WritePermissionsBlock(bytes.AsSpan(userId.Length + 2), permissions, permissionsBytes);
        return bytes;
    }

    internal static byte[] UpdateUser(Identifier userId, OptionsPatch patch)
    {
        return UpdateResource(patch, userId);
    }

    internal static byte[] CreateUser(string userName, string password, UserStatus status,
        Permissions? permissions = null, IReadOnlyDictionary<string, HeaderValue>? options = null)
    {
        CredentialBounds.ValidateUsername(userName);
        CredentialBounds.ValidatePassword(password);
        var userNameLength = Encoding.UTF8.GetByteCount(userName);
        var passwordLength = Encoding.UTF8.GetByteCount(password);
        var permissionsBytes = permissions is not null ? GetBytesFromPermissions(permissions) : [];
        var optionsBlock = OptionsBlock(options);
        var bytes = new byte[3 + userNameLength + passwordLength + 1
                             + (permissions is not null ? 4 + permissionsBytes.Length : 0) + optionsBlock.Length];
        var position = 0;

        bytes[position++] = (byte)userNameLength;
        position += Encoding.UTF8.GetBytes(userName, bytes.AsSpan(position, userNameLength));

        bytes[position++] = (byte)passwordLength;
        position += Encoding.UTF8.GetBytes(password, bytes.AsSpan(position, passwordLength));

        bytes[position++] = (byte)status;

        WritePermissionsBlock(bytes.AsSpan(position), permissions, permissionsBytes);
        optionsBlock.CopyTo(bytes.AsSpan(bytes.Length - optionsBlock.Length));
        return bytes;
    }

    private static void WritePermissionsBlock(Span<byte> destination, Permissions? permissions,
        byte[] permissionsBytes)
    {
        if (permissions is null)
        {
            destination[0] = 0;
            return;
        }

        destination[0] = 1;
        BinaryPrimitives.WriteInt32LittleEndian(destination[1..5], permissionsBytes.Length);
        permissionsBytes.CopyTo(destination[5..]);
    }

    private static byte[] GetBytesFromPermissions(Permissions data)
    {
        var writer = new ArrayBufferWriter<byte>();

        WriteFlag(writer, data.Global.ManageServers);
        WriteFlag(writer, data.Global.ReadServers);
        WriteFlag(writer, data.Global.ManageUsers);
        WriteFlag(writer, data.Global.ReadUsers);
        WriteFlag(writer, data.Global.ManageStreams);
        WriteFlag(writer, data.Global.ReadStreams);
        WriteFlag(writer, data.Global.ManageTopics);
        WriteFlag(writer, data.Global.ReadTopics);
        WriteFlag(writer, data.Global.PollMessages);
        WriteFlag(writer, data.Global.SendMessages);

        var hasStreams = data.Streams is { Count: > 0 };
        WriteFlag(writer, hasStreams);
        if (!hasStreams)
        {
            return writer.WrittenSpan.ToArray();
        }

        var remainingStreams = data.Streams!.Count;
        foreach (var (streamId, stream) in data.Streams)
        {
            BinaryPrimitives.WriteUInt32LittleEndian(writer.GetSpan(4), streamId);
            writer.Advance(4);
            WriteFlag(writer, stream.ManageStream);
            WriteFlag(writer, stream.ReadStream);
            WriteFlag(writer, stream.ManageTopics);
            WriteFlag(writer, stream.ReadTopics);
            WriteFlag(writer, stream.PollMessages);
            WriteFlag(writer, stream.SendMessages);

            var hasTopics = stream.Topics is { Count: > 0 };
            WriteFlag(writer, hasTopics);
            if (hasTopics)
            {
                var remainingTopics = stream.Topics!.Count;
                foreach (var (topicId, topic) in stream.Topics)
                {
                    BinaryPrimitives.WriteUInt32LittleEndian(writer.GetSpan(4), topicId);
                    writer.Advance(4);
                    WriteFlag(writer, topic.ManageTopic);
                    WriteFlag(writer, topic.ReadTopic);
                    WriteFlag(writer, topic.PollMessages);
                    WriteFlag(writer, topic.SendMessages);
                    WriteFlag(writer, --remainingTopics > 0);
                }
            }

            WriteFlag(writer, --remainingStreams > 0);
        }

        return writer.WrittenSpan.ToArray();
    }

    private static void WriteFlag(ArrayBufferWriter<byte> writer, bool value)
    {
        writer.GetSpan(1)[0] = value ? (byte)1 : (byte)0;
        writer.Advance(1);
    }

    /// <summary>
    ///     Encodes a PollMessages body (code 100), or with <paramref name="deferred" /> a PollMessagesDeferred body
    ///     (code 106): the same body followed by the wait, the minimum count, the byte limit and the request timeout.
    /// </summary>
    internal static void GetMessages(Span<byte> bytes, Consumer consumer, Identifier streamId, Identifier topicId,
        PollingStrategy pollingStrategy,
        uint count, bool autoCommit, uint? partitionId, DeferredPollOptions? deferred = null)
    {
        var position = WriteConsumerStreamAndTopic(bytes, consumer, streamId, topicId);

        // Encode partition_id with a flag byte: 1 = Some, 0 = None
        if (partitionId.HasValue)
        {
            bytes[position] = 1; // Flag byte: partition_id is Some
            BinaryPrimitives.WriteUInt32LittleEndian(bytes[(position + 1)..(position + 5)], partitionId.Value);
        }
        else
        {
            bytes[position] = 0; // Flag byte: partition_id is None
            BinaryPrimitives.WriteUInt32LittleEndian(bytes[(position + 1)..(position + 5)], 0); // Padding
        }

        WritePollingStrategy(bytes[(position + 5)..], pollingStrategy);
        BinaryPrimitives.WriteUInt32LittleEndian(bytes[(position + 14)..(position + 18)], count);

        bytes[position + 18] = autoCommit ? (byte)1 : (byte)0;
        if (deferred is not null)
        {
            var tail = bytes[(position + 19)..];
            BinaryPrimitives.WriteUInt64LittleEndian(tail, deferred.MaxWaitUs);
            BinaryPrimitives.WriteUInt32LittleEndian(tail[8..], deferred.MinCount);
            BinaryPrimitives.WriteUInt32LittleEndian(tail[12..], deferred.MaxBytes);
            BinaryPrimitives.WriteUInt64LittleEndian(tail[16..], deferred.RequestTimeoutUs);
        }
    }

    /// <summary>
    ///     Encodes a FetchMessages body (code 109): the consumer, stream and topic as code 100 carries them, the
    ///     budget and the limits of the whole reply, then each target with its position, the byte limit
    ///     <paramref name="targetMaxBytes" /> and the fence of <see cref="PollingStrategy.Context" />.
    /// </summary>
    internal static byte[] FetchMessages(Consumer consumer, Identifier streamId, Identifier topicId,
        DeferredPollOptions options, uint count, bool autoCommit, uint targetMaxBytes,
        IReadOnlyList<(uint PartitionId, PollingStrategy Strategy)> targets)
    {
        var fieldsOffset = ConsumerStreamAndTopicSize(consumer, streamId, topicId);
        var bytes = new byte[fieldsOffset + FetchFieldsSize + targets.Count * FetchTargetSize];
        WriteConsumerStreamAndTopic(bytes, consumer, streamId, topicId);
        var fields = bytes.AsSpan(fieldsOffset);
        BinaryPrimitives.WriteUInt64LittleEndian(fields, options.MaxWaitUs);
        BinaryPrimitives.WriteUInt64LittleEndian(fields[sizeof(ulong)..], options.RequestTimeoutUs);
        BinaryPrimitives.WriteUInt32LittleEndian(fields[FetchMinCountOffset..], options.MinCount);
        BinaryPrimitives.WriteUInt32LittleEndian(fields[FetchCountOffset..], count);
        BinaryPrimitives.WriteUInt32LittleEndian(fields[FetchMaxBytesOffset..], options.MaxBytes);
        fields[FetchAutoCommitOffset] = autoCommit ? (byte)1 : (byte)0;
        BinaryPrimitives.WriteUInt32LittleEndian(fields[FetchTargetsCountOffset..], (uint)targets.Count);
        var target = fields[FetchFieldsSize..];
        foreach (var (partitionId, strategy) in targets)
        {
            var fence = strategy.Context ?? default;
            BinaryPrimitives.WriteUInt32LittleEndian(target, partitionId);
            WritePollingStrategy(target[FetchTargetStrategyOffset..], strategy);
            BinaryPrimitives.WriteUInt32LittleEndian(target[FetchTargetMaxBytesOffset..], targetMaxBytes);
            BinaryPrimitives.WriteUInt64LittleEndian(target[FetchTargetFenceOffset..], fence.Incarnation);
            BinaryPrimitives.WriteUInt64LittleEndian(target[(FetchTargetFenceOffset + sizeof(ulong))..],
                fence.OwnerGeneration);
            target = target[FetchTargetSize..];
        }

        return bytes;
    }

    /// <summary>Whether a FetchMessages body commits the offsets of what it reads.</summary>
    internal static bool FetchAutoCommits(ReadOnlySpan<byte> body)
    {
        return body[FetchFieldsOffset(body) + FetchAutoCommitOffset] != 0;
    }

    /// <summary>Whether a PollMessages, PollMessagesDeferred or FetchMessages body commits what it reads.</summary>
    internal static bool ReadAutoCommits(int code, ReadOnlySpan<byte> body)
    {
        return code switch
        {
            CommandCodes.FETCH_MESSAGES_CODE => FetchAutoCommits(body),
            CommandCodes.POLL_MESSAGES_DEFERRED_CODE => body.Length > DEFERRED_POLL_TAIL_SIZE
                                                        && body[^(DEFERRED_POLL_TAIL_SIZE + 1)] != 0,
            CommandCodes.POLL_MESSAGES_CODE => body.Length > 0 && body[^1] != 0,
            _ => false
        };
    }

    /// <summary>Whether a FetchMessages body moves its consumer: it commits, or a target starts at Next.</summary>
    internal static bool FetchMovesConsumer(ReadOnlySpan<byte> body)
    {
        if (FetchAutoCommits(body))
        {
            return true;
        }

        var next = GetPollingStrategyByte(MessagePolling.Next);
        for (var targets = FetchTargets(body); !targets.IsEmpty; targets = targets[FetchTargetSize..])
        {
            if (targets[FetchTargetStrategyOffset] == next)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>The partition and the incarnation of each target of a FetchMessages body, in body order.</summary>
    internal static (uint PartitionId, ulong Incarnation)[] FetchTargetFences(ReadOnlySpan<byte> body)
    {
        var targets = FetchTargets(body);
        var fences = new (uint PartitionId, ulong Incarnation)[targets.Length / FetchTargetSize];
        for (var index = 0; index < fences.Length; index++)
        {
            var target = targets[(index * FetchTargetSize)..];
            fences[index] = (BinaryPrimitives.ReadUInt32LittleEndian(target),
                BinaryPrimitives.ReadUInt64LittleEndian(target[FetchTargetFenceOffset..]));
        }

        return fences;
    }

    private static ReadOnlySpan<byte> FetchTargets(ReadOnlySpan<byte> body)
    {
        return body[(FetchFieldsOffset(body) + FetchFieldsSize)..];
    }

    private static int FetchFieldsOffset(ReadOnlySpan<byte> body)
    {
        var streamId = ConsumerKindSize + IdentifierSize(body, ConsumerKindSize);
        var topicId = streamId + IdentifierSize(body, streamId);
        return topicId + IdentifierSize(body, topicId);
    }

    private static int IdentifierSize(ReadOnlySpan<byte> body, int position)
    {
        return IdentifierPrefixSize + body[position + 1];
    }

    private static int ConsumerStreamAndTopicSize(Consumer consumer, Identifier streamId, Identifier topicId)
    {
        return 1 + 2 + consumer.ConsumerId.Length + 2 + streamId.Length + 2 + topicId.Length;
    }

    private static int WriteConsumerStreamAndTopic(Span<byte> bytes, Consumer consumer, Identifier streamId,
        Identifier topicId)
    {
        bytes[0] = GetConsumerTypeByte(consumer.Type);
        bytes.WriteBytesFromIdentifier(consumer.ConsumerId, 1);
        var position = 1 + consumer.ConsumerId.Length + 2;
        bytes.WriteBytesFromStreamAndTopicIdentifiers(streamId, topicId, position);
        return position + 2 + streamId.Length + 2 + topicId.Length;
    }

    private static void WritePollingStrategy(Span<byte> bytes, PollingStrategy pollingStrategy)
    {
        bytes[0] = GetPollingStrategyByte(pollingStrategy.Kind);
        BinaryPrimitives.WriteUInt64LittleEndian(bytes[1..PollingStrategySize], pollingStrategy.Value);
    }

    [ThreadStatic]
    private static XxHash3? s_batchHasher;

    [ThreadStatic]
    private static byte[]? s_idBlock;

    [ThreadStatic]
    private static int s_idBlockOffset;

    private const int IdBlockBytes = 256 * 16;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static UInt128 NextMessageId()
    {
        var block = s_idBlock;
        var offset = s_idBlockOffset;
        if (block is null || offset >= block.Length)
        {
            block ??= s_idBlock = new byte[IdBlockBytes];
            Random.Shared.NextBytes(block);
            offset = 0;
        }
        var id = BinaryPrimitives.ReadUInt128LittleEndian(block.AsSpan(offset, 16));
        s_idBlockOffset = offset + 16;
        return id == 0 ? UInt128.One : id;
    }

    /// <summary>
    ///     Encodes a SendMessages body: routing metadata followed by one canonical batch record
    ///     (a 256-byte batch header plus per-message frames). The server stamps
    ///     <c>partition_id</c>, <c>base_offset</c>, and <c>base_timestamp</c>. They stay zero here.
    /// </summary>
    internal static int CreateMessage(Span<byte> bytes, Identifier streamId, Identifier topicId,
        Partitioning partitioning, ReadOnlySpan<Message> messages, IMessageEncryptor? encryptor = null)
    {
        if (messages.IsEmpty)
        {
            throw new ArgumentException("Batch must contain at least one message.", nameof(messages));
        }

        var metadataLength = 2 + streamId.Length + 2 + topicId.Length + 2 + partitioning.Length + 4;
        BinaryPrimitives.WriteInt32LittleEndian(bytes[..4], metadataLength);
        bytes.WriteBytesFromStreamAndTopicIdentifiers(streamId, topicId, 4);
        var position = 2 + streamId.Length + 2 + topicId.Length + 4;
        bytes.WriteBytesFromPartitioning(partitioning, position);
        position += 2 + partitioning.Length;
        BinaryPrimitives.WriteInt32LittleEndian(bytes[position..(position + 4)], messages.Length);
        position += 4;

        // The producer owns message ids: a zero id is minted before the frame checksum covers it.
        var originTimestamp = ulong.MaxValue;
        for (var i = 0; i < messages.Length; i++)
        {
            var message = messages[i];
            var hdr = message.Header;
            if (hdr.Id == 0)
            {
                message.Header = hdr with { Id = NextMessageId() };
            }
            if (hdr.OriginTimestamp < originTimestamp)
            {
                originTimestamp = hdr.OriginTimestamp;
            }
        }

        var batchStart = position;
        bytes[batchStart..(batchStart + BatchWireFormat.BATCH_HEADER_SIZE)].Clear();
        position += BatchWireFormat.BATCH_HEADER_SIZE;
        var blobStart = position;
        var offsetDelta = 0u;

        // One scratch buffer reused across the batch (grown on demand). Holds plaintext headers, so it is
        // returned cleared on every path, including a mid-batch throw from the encryptor or header serialization.
        byte[]? headerScratch = null;
        ulong[]? rentedChecksums = messages.Length > 128 ? ArrayPool<ulong>.Shared.Rent(messages.Length) : null;
        Span<ulong> frameChecksums = rentedChecksums is not null
            ? rentedChecksums.AsSpan(0, messages.Length)
            : stackalloc ulong[messages.Length];
        try
        {
            for (var i = 0; i < messages.Length; i++)
            {
                var message = messages[i];
                var header = message.Header;
                var timestampDelta = header.OriginTimestamp - originTimestamp;
                if (timestampDelta > uint.MaxValue)
                {
                    throw new ArgumentException(
                        $"Message origin timestamp runs {timestampDelta} microseconds ahead of the batch's " +
                        $"earliest one; the frame field holds at most {uint.MaxValue}.", nameof(messages));
                }

                var frameStart = position;
                var payloadStart = frameStart + BatchWireFormat.FRAME_HEADER_SIZE;

                int payloadLength;
                if (encryptor is null)
                {
                    var payloadSpan = message.Payload.Span;
                    payloadLength = payloadSpan.Length;
                    payloadSpan.CopyTo(bytes.Slice(payloadStart, payloadLength));
                }
                else
                {
                    // Bound the destination to this message's reserved share of the buffer so an encryptor that
                    // overruns its GetMaxEncryptedLength contract fails fast here instead of corrupting the batch.
                    Span<byte> payloadDestination =
                        bytes.Slice(payloadStart, encryptor.GetMaxEncryptedLength(message.Payload.Length));
                    payloadLength = encryptor.Encrypt(message.Payload.Span, payloadDestination);
                }

                ReadOnlyMemory<byte> rawHeaders = message.RawUserHeaders;
                var plainHeadersLength =
                    rawHeaders.IsEmpty ? HeadersByteLength(message.UserHeaders) : rawHeaders.Length;
                var headersStart = payloadStart + payloadLength;
                var headersLength = 0;
                if (plainHeadersLength > 0)
                {
                    if (encryptor is null)
                    {
                        headersLength = plainHeadersLength;
                        Span<byte> headersDestination = bytes.Slice(headersStart, headersLength);
                        if (rawHeaders.IsEmpty)
                        {
                            WriteHeadersTo(headersDestination, message.UserHeaders!);
                        }
                        else
                        {
                            rawHeaders.Span.CopyTo(headersDestination);
                        }
                    }
                    else
                    {
                        Span<byte> headersDestination =
                            bytes.Slice(headersStart, encryptor.GetMaxEncryptedLength(plainHeadersLength));
                        if (rawHeaders.IsEmpty)
                        {
                            if (headerScratch is null || headerScratch.Length < plainHeadersLength)
                            {
                                if (headerScratch is not null)
                                {
                                    ArrayPool<byte>.Shared.Return(headerScratch, true);
                                }

                                headerScratch = ArrayPool<byte>.Shared.Rent(plainHeadersLength);
                            }

                            WriteHeadersTo(headerScratch.AsSpan(0, plainHeadersLength), message.UserHeaders!);
                            headersLength = encryptor.Encrypt(headerScratch.AsSpan(0, plainHeadersLength),
                                headersDestination);
                        }
                        else
                        {
                            headersLength = encryptor.Encrypt(rawHeaders.Span, headersDestination);
                        }
                    }
                }

                BinaryPrimitives.WriteUInt128LittleEndian(bytes.Slice(frameStart + 8, 16), header.Id);
                BinaryPrimitives.WriteUInt32LittleEndian(bytes.Slice(frameStart + 24, 4), offsetDelta);
                BinaryPrimitives.WriteUInt32LittleEndian(bytes.Slice(frameStart + 28, 4), (uint)timestampDelta);
                BinaryPrimitives.WriteInt32LittleEndian(bytes.Slice(frameStart + 32, 4), headersLength);
                BinaryPrimitives.WriteInt32LittleEndian(bytes.Slice(frameStart + 36, 4), payloadLength);
                // Reserved must be zero on the wire. The server rejects non-zero values.
                BinaryPrimitives.WriteUInt64LittleEndian(bytes.Slice(frameStart + 40, 8), 0);

                position = headersStart + headersLength;
                var frameChecksum = XxHash3.HashToUInt64(bytes.Slice(frameStart + 8, position - (frameStart + 8)));
                BinaryPrimitives.WriteUInt64LittleEndian(bytes.Slice(frameStart, 8), frameChecksum);
                frameChecksums[i] = frameChecksum;
                offsetDelta++;
            }

            var batchLength = (ulong)(BatchWireFormat.BATCH_HEADER_SIZE + (position - blobStart));
            BinaryPrimitives.WriteUInt64LittleEndian(bytes.Slice(batchStart + 24, 8), originTimestamp);
            BinaryPrimitives.WriteUInt64LittleEndian(bytes.Slice(batchStart + 32, 8), batchLength);
            BinaryPrimitives.WriteUInt32LittleEndian(bytes.Slice(batchStart + 48, 4), (uint)messages.Length);
            var batchChecksum = CalculateBatchChecksum(bytes, batchStart, frameChecksums);
            BinaryPrimitives.WriteUInt64LittleEndian(bytes.Slice(batchStart + 40, 8), batchChecksum);
        }
        finally
        {
            if (rentedChecksums is not null)
            {
                ArrayPool<ulong>.Shared.Return(rentedChecksums);
            }
            if (headerScratch is not null)
            {
                ArrayPool<byte>.Shared.Return(headerScratch, true);
            }
        }

        return position;
    }

    /// <summary>
    ///     Batch checksum: XXH3-64 over the batch header meta fields followed by each frame's stored
    ///     8-byte checksum field in message order. Bodies are bound transitively through the
    ///     per-frame checksums. The header fields must already be backpatched into <paramref name="bytes" />.
    /// </summary>
    private static ulong CalculateBatchChecksum(ReadOnlySpan<byte> bytes, int batchStart,
        ReadOnlySpan<ulong> frameChecksums)
    {
        var hasher = s_batchHasher ??= new XxHash3();
        hasher.Reset();
        hasher.Append(bytes.Slice(batchStart, 40));
        hasher.Append(bytes.Slice(batchStart + 48, 4));
        if (BitConverter.IsLittleEndian)
        {
            hasher.Append(MemoryMarshal.AsBytes(frameChecksums));
        }
        else
        {
            Span<byte> le = stackalloc byte[8];
            for (var i = 0; i < frameChecksums.Length; i++)
            {
                BinaryPrimitives.WriteUInt64LittleEndian(le, frameChecksums[i]);
                hasher.Append(le);
            }
        }

        return hasher.GetCurrentHashAsUInt64();
    }

    internal static int HeadersByteLength(Dictionary<HeaderKey, HeaderValue>? headers)
    {
        if (headers is null)
        {
            return 0;
        }

        var length = 0;
        foreach (KeyValuePair<HeaderKey, HeaderValue> kvp in headers)
        {
            length += 1 + 4 + kvp.Key.Value.Length + 1 + 4 + kvp.Value.Value.Length;
        }

        return length;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static byte HeaderKindToByte(HeaderKind kind)
    {
        return kind switch
        {
            HeaderKind.Raw => 1,
            HeaderKind.String => 2,
            HeaderKind.Bool => 3,
            HeaderKind.Int8 => 4,
            HeaderKind.Int16 => 5,
            HeaderKind.Int32 => 6,
            HeaderKind.Int64 => 7,
            HeaderKind.Int128 => 8,
            HeaderKind.Uint8 => 9,
            HeaderKind.Uint16 => 10,
            HeaderKind.Uint32 => 11,
            HeaderKind.Uint64 => 12,
            HeaderKind.Uint128 => 13,
            HeaderKind.Float => 14,
            HeaderKind.Double => 15,
            _ => throw new ArgumentOutOfRangeException(nameof(kind), kind, null)
        };
    }

    internal static void WriteHeadersTo(Span<byte> destination, Dictionary<HeaderKey, HeaderValue> headers)
    {
        var pos = 0;
        foreach (KeyValuePair<HeaderKey, HeaderValue> kvp in headers)
        {
            destination[pos++] = HeaderKindToByte(kvp.Key.Kind);
            BinaryPrimitives.WriteInt32LittleEndian(destination[pos..(pos + 4)], kvp.Key.Value.Length);
            pos += 4;
            kvp.Key.Value.CopyTo(destination[pos..(pos + kvp.Key.Value.Length)]);
            pos += kvp.Key.Value.Length;

            destination[pos++] = HeaderKindToByte(kvp.Value.Kind);
            BinaryPrimitives.WriteInt32LittleEndian(destination[pos..(pos + 4)], kvp.Value.Value.Length);
            pos += 4;
            kvp.Value.Value.CopyTo(destination[pos..(pos + kvp.Value.Value.Length)]);
            pos += kvp.Value.Value.Length;
        }
    }

    internal static byte[] CreateStream(string name, IReadOnlyDictionary<string, HeaderValue>? options = null)
    {
        var nameLength = WireName.ByteCount(name, nameof(name));
        var optionsBlock = OptionsBlock(options);
        var bytes = new byte[1 + nameLength + optionsBlock.Length];
        bytes[0] = (byte)nameLength;
        Encoding.UTF8.GetBytes(name, bytes.AsSpan(1, nameLength));
        optionsBlock.CopyTo(bytes.AsSpan(1 + nameLength));
        return bytes;
    }

    internal static byte[] UpdateStream(Identifier streamId, OptionsPatch patch)
    {
        return UpdateResource(patch, streamId);
    }

    internal static byte[] CreateGroup(Identifier streamId, Identifier topicId, string name)
    {
        var nameLength = WireName.ByteCount(name, nameof(name));
        Span<byte> bytes = stackalloc byte[2 + streamId.Length + 2 + topicId.Length + 1 + nameLength];
        bytes.WriteBytesFromStreamAndTopicIdentifiers(streamId, topicId);
        var position = 2 + streamId.Length + 2 + topicId.Length;
        bytes[position] = (byte)nameLength;
        Encoding.UTF8.GetBytes(name, bytes[(position + 1)..]);
        return bytes.ToArray();
    }

    internal static byte[] JoinGroup(Identifier streamId, Identifier topicId, Identifier groupId)
    {
        Span<byte> bytes = stackalloc byte[2 + streamId.Length + 2 + topicId.Length + groupId.Length + 2];
        bytes.WriteBytesFromStreamAndTopicIdentifiers(streamId, topicId);
        var position = 2 + streamId.Length + 2 + topicId.Length;
        bytes.WriteBytesFromIdentifier(groupId, position);
        return bytes.ToArray();
    }

    internal static byte[] LeaveGroup(Identifier streamId, Identifier topicId, Identifier groupId)
    {
        Span<byte> bytes = stackalloc byte[2 + streamId.Length + 2 + topicId.Length + groupId.Length + 2];
        bytes.WriteBytesFromStreamAndTopicIdentifiers(streamId, topicId);
        var position = 2 + streamId.Length + 2 + topicId.Length;
        bytes.WriteBytesFromIdentifier(groupId, position);
        return bytes.ToArray();
    }

    internal static byte[] DeleteGroup(Identifier streamId, Identifier topicId, Identifier groupId)
    {
        Span<byte> bytes = stackalloc byte[2 + streamId.Length + 2 + topicId.Length + groupId.Length + 2];
        bytes.WriteBytesFromStreamAndTopicIdentifiers(streamId, topicId);
        var position = 2 + streamId.Length + 2 + topicId.Length;
        bytes.WriteBytesFromIdentifier(groupId, position);
        return bytes.ToArray();
    }

    /// <summary>
    ///     Encodes a validated list request: the identifiers of its parents, then the page block
    ///     <c>[order:u8][descending:u8][limit:u32][cursor_len:u8][cursor][name_len:u8][name]</c>. A length of 0 means
    ///     no cursor or no name.
    /// </summary>
    internal static byte[] GetPage(NamedPageQuery query, params Identifier[] parents)
    {
        var page = query.Page;
        var cursor = page.Cursor is { } next ? next.Bytes : ReadOnlySpan<byte>.Empty;
        var nameLength = query.Name is null ? 0 : Encoding.UTF8.GetByteCount(query.Name);
        var bytes = new byte[parents.Sum(parent => 2 + parent.Length) + PAGE_BLOCK_FIXED_SIZE + cursor.Length
                             + nameLength];
        var position = 0;
        foreach (var parent in parents)
        {
            bytes.AsSpan().WriteBytesFromIdentifier(parent, position);
            position += 2 + parent.Length;
        }

        bytes[position++] = (byte)page.Order;
        bytes[position++] = page.Descending ? (byte)1 : (byte)0;
        BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(position, 4), page.Limit);
        position += 4;
        bytes[position++] = (byte)cursor.Length;
        cursor.CopyTo(bytes.AsSpan(position));
        position += cursor.Length;
        bytes[position++] = (byte)nameLength;
        if (query.Name is not null)
        {
            Encoding.UTF8.GetBytes(query.Name, bytes.AsSpan(position));
        }

        return bytes;
    }

    internal static byte[] GetGroup(Identifier streamId, Identifier topicId, Identifier groupId)
    {
        Span<byte> bytes = stackalloc byte[2 + streamId.Length + 2 + topicId.Length + groupId.Length + 2];
        bytes.WriteBytesFromStreamAndTopicIdentifiers(streamId, topicId);
        var position = 2 + streamId.Length + 2 + topicId.Length;
        bytes.WriteBytesFromIdentifier(groupId, position);
        return bytes.ToArray();
    }

    internal static byte[] UpdateTopic(Identifier streamId, Identifier topicId, OptionsPatch patch)
    {
        return UpdateResource(patch, streamId, topicId);
    }

    internal static byte[] CreateTopic(Identifier streamId, string name, uint partitionCount,
        IReadOnlyDictionary<string, HeaderValue>? options = null)
    {
        var nameLength = WireName.ByteCount(name, nameof(name));
        var optionsBlock = OptionsBlock(options);
        var bytes = new byte[2 + streamId.Length + 4 + 1 + nameLength + optionsBlock.Length];
        bytes.AsSpan().WriteBytesFromIdentifier(streamId);
        var position = 2 + streamId.Length;
        BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(position, 4), partitionCount);
        position += 4;
        bytes[position] = (byte)nameLength;
        Encoding.UTF8.GetBytes(name, bytes.AsSpan(position + 1, nameLength));
        optionsBlock.CopyTo(bytes.AsSpan(position + 1 + nameLength));
        return bytes;
    }

    /// <summary>
    ///     <c>[scope:u8][identifiers][reset_count:u8][reset_key:u8 len + name]*[options to end of body]</c>, the
    ///     identifiers being the stream and topic, the stream, or the user the update targets.
    /// </summary>
    private static byte[] UpdateResource(OptionsPatch patch, params Identifier[] targets)
    {
        var optionsBlock = OptionsBlock(patch.Set);
        var resetLength = patch.Reset.Sum(key => 1 + WireName.ByteCount(key, nameof(patch.Reset)));
        var bytes = new byte[1 + targets.Sum(target => 2 + target.Length) + 1 + resetLength + optionsBlock.Length];
        var position = 0;
        bytes[position++] = (byte)patch.Scope;
        foreach (var target in targets)
        {
            bytes.AsSpan().WriteBytesFromIdentifier(target, position);
            position += 2 + target.Length;
        }

        bytes[position++] = (byte)patch.Reset.Count;
        foreach (var key in patch.Reset)
        {
            bytes[position] = (byte)Encoding.UTF8.GetBytes(key, bytes.AsSpan(position + 1));
            position += 1 + bytes[position];
        }

        optionsBlock.CopyTo(bytes.AsSpan(position));
        return bytes;
    }

    /// <summary>
    ///     An options block in ascending key byte order, the order the server writes its own blocks in, so a
    ///     request is byte-identical to the one any other SDK sends for the same options.
    /// </summary>
    private static byte[] OptionsBlock(IReadOnlyDictionary<string, HeaderValue>? options)
    {
        if (options is null || options.Count == 0)
        {
            return [];
        }

        List<(HeaderKey Key, HeaderValue Value)> entries = options
            .Select(option => (HeaderKey.FromString(option.Key), option.Value))
            .ToList();
        entries.Sort((left, right) => left.Key.Value.AsSpan().SequenceCompareTo(right.Key.Value));

        var block = new byte[entries.Sum(entry => 1 + 4 + entry.Key.Value.Length + 1 + 4 + entry.Value.Value.Length)];
        var position = 0;
        foreach (var (key, value) in entries)
        {
            position = WriteOptionField(block, position, key.Kind, key.Value);
            position = WriteOptionField(block, position, value.Kind, value.Value);
        }

        return block;
    }

    private static int WriteOptionField(byte[] block, int position, HeaderKind kind, byte[] value)
    {
        block[position] = HeaderKindToByte(kind);
        BinaryPrimitives.WriteInt32LittleEndian(block.AsSpan(position + 1, 4), value.Length);
        value.CopyTo(block, position + 5);
        return position + 5 + value.Length;
    }

    internal static byte[] GetTopicById(Identifier streamId, Identifier topicId)
    {
        Span<byte> bytes = stackalloc byte[2 + streamId.Length + 2 + topicId.Length];
        bytes.WriteBytesFromStreamAndTopicIdentifiers(streamId, topicId);
        return bytes.ToArray();
    }


    internal static byte[] DeleteTopic(Identifier streamId, Identifier topicId)
    {
        Span<byte> bytes = stackalloc byte[2 + streamId.Length + 2 + topicId.Length];
        bytes.WriteBytesFromStreamAndTopicIdentifiers(streamId, topicId);
        return bytes.ToArray();
    }

    internal static byte[] UpdateOffset(Identifier streamId, Identifier topicId, Consumer consumer, ulong offset,
        uint? partitionId)
    {
        Span<byte> bytes = stackalloc byte[ConsumerStreamAndTopicSize(consumer, streamId, topicId) + 14];
        var position = WriteConsumerStreamAndTopic(bytes, consumer, streamId, topicId);

        // Encode partition_id with a flag byte: 1 = Some, 0 = None
        if (partitionId.HasValue)
        {
            bytes[position] = 1; // Flag byte: partition_id is Some
            BinaryPrimitives.WriteUInt32LittleEndian(bytes[(position + 1)..(position + 5)], partitionId.Value);
        }
        else
        {
            bytes[position] = 0; // Flag byte: partition_id is None
            BinaryPrimitives.WriteUInt32LittleEndian(bytes[(position + 1)..(position + 5)], 0); // Padding
        }

        BinaryPrimitives.WriteUInt64LittleEndian(bytes[(position + 5)..(position + 13)], offset);
        bytes[position + 13] = AckQuorum;
        return bytes.ToArray();
    }

    internal static byte[] GetOffset(Identifier streamId, Identifier topicId, Consumer consumer, uint? partitionId)
    {
        Span<byte> bytes = stackalloc byte[ConsumerStreamAndTopicSize(consumer, streamId, topicId) + 5];
        var position = WriteConsumerStreamAndTopic(bytes, consumer, streamId, topicId);

        // Encode partition_id with a flag byte: 1 = Some, 0 = None
        if (partitionId.HasValue)
        {
            bytes[position] = 1; // Flag byte: partition_id is Some
            BinaryPrimitives.WriteUInt32LittleEndian(bytes[(position + 1)..(position + 5)], partitionId.Value);
        }
        else
        {
            bytes[position] = 0; // Flag byte: partition_id is None
            BinaryPrimitives.WriteUInt32LittleEndian(bytes[(position + 1)..(position + 5)], 0); // Padding
        }

        return bytes.ToArray();
    }

    internal static byte[] CreatePartitions(Identifier streamId, Identifier topicId, uint partitionsCount)
    {
        Span<byte> bytes = stackalloc byte[2 + streamId.Length + 2 + topicId.Length + sizeof(int)];
        bytes.WriteBytesFromStreamAndTopicIdentifiers(streamId, topicId);
        var position = 2 + streamId.Length + 2 + topicId.Length;
        BinaryPrimitives.WriteUInt32LittleEndian(bytes[position..(position + 4)], partitionsCount);
        return bytes.ToArray();
    }

    internal static byte[] DeletePartitions(Identifier streamId, Identifier topicId, uint partitionsCount)
    {
        Span<byte> bytes = stackalloc byte[2 + streamId.Length + 2 + topicId.Length + sizeof(int)];
        bytes.WriteBytesFromStreamAndTopicIdentifiers(streamId, topicId);
        var position = 2 + streamId.Length + 2 + topicId.Length;
        BinaryPrimitives.WriteUInt32LittleEndian(bytes[position..(position + 4)], partitionsCount);
        return bytes.ToArray();
    }

    internal static byte[] DeleteSegments(Identifier streamId, Identifier topicId, uint partitionId,
        uint segmentsCount)
    {
        // Binary format: [stream_id_bytes][topic_id_bytes][partition_id: u32 LE][segments_count: u32 LE]
        Span<byte> bytes =
            stackalloc byte[2 + streamId.Length + 2 + topicId.Length + sizeof(int) + sizeof(int)];
        bytes.WriteBytesFromStreamAndTopicIdentifiers(streamId, topicId);
        var position = 2 + streamId.Length + 2 + topicId.Length;
        BinaryPrimitives.WriteUInt32LittleEndian(bytes[position..(position + 4)], partitionId);
        position += 4;
        BinaryPrimitives.WriteUInt32LittleEndian(bytes[position..(position + 4)], segmentsCount);
        return bytes.ToArray();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static byte GetConsumerTypeByte(ConsumerType type)
    {
        return type switch
        {
            ConsumerType.Consumer => 1,
            ConsumerType.ConsumerGroup => 2,
            _ => throw new ArgumentOutOfRangeException()
        };
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static byte GetPollingStrategyByte(MessagePolling pollingStrategy)
    {
        return pollingStrategy switch
        {
            MessagePolling.Offset => 1,
            MessagePolling.Timestamp => 2,
            MessagePolling.First => 3,
            MessagePolling.Last => 4,
            MessagePolling.Next => 5,
            _ => throw new ArgumentOutOfRangeException()
        };
    }

    internal static byte[] GetSnapshot(SnapshotCompression compression, IList<SystemSnapshotType> snapshotTypes)
    {
        // Binary format: [compression_code: u8] [types_count: u8] [type_code_1: u8] [type_code_2: u8] ...
        var length = 1 + 1 + snapshotTypes.Count;
        Span<byte> bytes = stackalloc byte[length];
        bytes[0] = (byte)compression;
        bytes[1] = (byte)snapshotTypes.Count;
        for (var i = 0; i < snapshotTypes.Count; i++)
        {
            bytes[2 + i] = (byte)snapshotTypes[i];
        }

        return bytes.ToArray();
    }

    /// <summary>
    ///     Encodes a validated metadata changes query:
    ///     <c>[start:u8][cursor:44][has_since:u8][since:u64]?[has_until:u8][until:u64]?[limit:u32][groups_count:u8][group:u8]*[token_len:u16][token]</c>.
    ///     The cursor is all zero unless the query starts after one, and groups keep the caller's order.
    /// </summary>
    internal static byte[] GetMetadataChanges(MetadataChangesQuery query)
    {
        var groups = query.Groups.Count > byte.MaxValue ? query.Groups.Distinct().ToArray() : query.Groups;
        var groupsCount = groups.Count;
        var token = query.Start.PageToken is { } pageToken ? pageToken.Payload : ReadOnlySpan<byte>.Empty;
        var length = 1 + MetadataChangeCursor.SIZE + (query.Since.HasValue ? 9 : 1) + (query.Until.HasValue ? 9 : 1)
                     + 4 + 1 + groupsCount + 2 + token.Length;
        var bytes = new byte[length];
        bytes[0] = (byte)query.Start.Mode;
        query.Start.Cursor?.WriteTo(bytes.AsSpan(1, MetadataChangeCursor.SIZE));
        var position = 1 + MetadataChangeCursor.SIZE;
        foreach (var bound in new[] { query.Since, query.Until })
        {
            bytes[position++] = bound.HasValue ? (byte)1 : (byte)0;
            if (bound is { } value)
            {
                BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(position, 8), value);
                position += 8;
            }
        }

        BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(position, 4), query.Limit);
        position += 4;
        bytes[position++] = (byte)groupsCount;
        for (var index = 0; index < groupsCount; index++)
        {
            bytes[position++] = (byte)groups[index];
        }

        BinaryPrimitives.WriteUInt16LittleEndian(bytes.AsSpan(position, 2), (ushort)token.Length);
        position += 2;
        token.CopyTo(bytes.AsSpan(position));
        return bytes;
    }

    internal static byte[] DeleteOffset(Identifier streamId, Identifier topicId, Consumer consumer, uint? partitionId)
    {
        Span<byte> bytes = stackalloc byte[ConsumerStreamAndTopicSize(consumer, streamId, topicId) + 6];
        var position = WriteConsumerStreamAndTopic(bytes, consumer, streamId, topicId);

        // Encode partition_id with a flag byte: 1 = Some, 0 = None
        if (partitionId.HasValue)
        {
            bytes[position] = 1; // Flag byte: partition_id is Some
            BinaryPrimitives.WriteUInt32LittleEndian(bytes[(position + 1)..(position + 5)], partitionId.Value);
        }
        else
        {
            bytes[position] = 0; // Flag byte: partition_id is None
            BinaryPrimitives.WriteUInt32LittleEndian(bytes[(position + 1)..(position + 5)], 0); // Padding
        }

        bytes[position + 5] = AckQuorum;
        return bytes.ToArray();
    }
}
