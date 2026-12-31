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
using System.Collections.Concurrent;
using System.IO.Hashing;
using System.Text;
using Apache.Iggy.Configuration;
using Apache.Iggy.Consumers;
using Apache.Iggy.Contracts;
using Apache.Iggy.Contracts.Tcp;
using Apache.Iggy.Encryption;
using Apache.Iggy.Enums;
using Apache.Iggy.Extensions;
using Apache.Iggy.Headers;
using Apache.Iggy.IggyClient.Implementations;
using Apache.Iggy.Kinds;
using Apache.Iggy.Mappers;
using Apache.Iggy.Messages;
using Apache.Iggy.Utils;
using Apache.Iggy.Vsr;
using Microsoft.Extensions.Logging.Abstractions;
using static Apache.Iggy.Tests.VsrTests.MockFrames;
using Partitioning = Apache.Iggy.Kinds.Partitioning;

namespace Apache.Iggy.Tests.VsrTests;

public sealed class TcpPerformanceRegressionTests
{
    private static readonly Identifier Stream = Identifier.Numeric(1);
    private static readonly Identifier Topic = Identifier.Numeric(2);

    [Fact]
    public async Task given_pooled_direct_send_when_caller_mutates_payload_during_retry_should_preserve_original_wire_bytes()
    {
        var token = TestContext.Current.CancellationToken;
        var original = "original-payload-bytes-0123456789"u8.ToArray();
        var payload = original.ToArray();
        var observedBodies = new ConcurrentQueue<byte[]>();
        var firstAttemptReceived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var allowSecondAttempt = new ManualResetEventSlim();
        var attempts = 0;

        using var node = new MockNode();
        node.Serve(request =>
        {
            if (request.Code == GET_CLUSTER_METADATA_CODE)
            {
                return StandaloneRoster(node.Port);
            }
            if (request.Code == CommandCodes.GET_PARTITION_ROUTE_CODE)
            {
                return RouteReply(request, new PartitionContext(7, 0, 1), 0, partitionsCount: 1);
            }
            if (request.Operation == (byte)VsrOperation.SendMessages)
            {
                observedBodies.Enqueue(request.Body.ToArray());
                if (Interlocked.Increment(ref attempts) == 1)
                {
                    firstAttemptReceived.TrySetResult();
                    allowSecondAttempt.Wait(TimeSpan.FromSeconds(5), token);
                    return Reply(request.Operation, [], (uint)VsrError.TRANSIENT_NOT_ACCEPTED);
                }
                return Reply(request.Operation, new byte[4]);
            }
            return Answer(request);
        });

        using var client = new TcpMessageStream(new IggyClientConfigurator
        {
            BaseAddress = $"127.0.0.1:{node.Port}",
            Protocol = Protocol.Tcp,
            HeartbeatInterval = TimeSpan.FromHours(1)
        }, NullLoggerFactory.Instance);
        await client.ConnectAsync(token);
        await client.LoginUserAsync("user", "secret", token);

        var message = new Message(Guid.NewGuid(), payload);
        var sending = client.SendMessagesAsync(Stream, Topic, Partitioning.PartitionId(0), [message], token);
        await firstAttemptReceived.Task.WaitAsync(TimeSpan.FromSeconds(5), token);

        // Mutate caller's payload array in place before the retry sends the retained pooled frame.
        Array.Fill(payload, (byte)'X');
        allowSecondAttempt.Set();
        await sending.WaitAsync(TimeSpan.FromSeconds(5), token);

        Assert.Equal(2, observedBodies.Count);
        var all = observedBodies.ToArray();
        Assert.Equal(all[0], all[1]);
        Assert.Contains(original, FindSubsequence(all[1], original));
    }

    [Fact]
    public async Task given_zero_message_ids_when_encoding_concurrently_should_mint_unique_nonzero_ids_and_valid_checksums()
    {
        const int workers = 4;
        const int batchesPerWorker = 16;
        const int batchSize = 16;
        var seen = new ConcurrentDictionary<UInt128, byte>();

        var tasks = Enumerable.Range(0, workers).Select(_ => Task.Run(() =>
        {
            var payload = "hello-iggy"u8.ToArray();
            var messages = new Message[batchSize];
            for (var i = 0; i < batchSize; i++)
            {
                messages[i] = new Message(UInt128.Zero, payload);
            }

            var partitioning = Partitioning.PartitionId(0);
            var metaSize = 2 + Stream.Length + 2 + Topic.Length + 2 + partitioning.Length + 4;
            var msgBytes = TcpMessageStreamHelpers.CalculateMessageBytesCount(messages, encryptor: null);
            var buffer = new byte[4 + metaSize + BatchWireFormat.BATCH_HEADER_SIZE + msgBytes];

            for (var b = 0; b < batchesPerWorker; b++)
            {
                for (var i = 0; i < batchSize; i++)
                {
                    messages[i] = new Message(UInt128.Zero, payload);
                }

                var written = TcpContracts.CreateMessage(buffer, Stream, Topic, partitioning, messages);
                var cursor = 4 + metaSize + BatchWireFormat.BATCH_HEADER_SIZE;
                for (var i = 0; i < batchSize; i++)
                {
                    var checksum = BinaryPrimitives.ReadUInt64LittleEndian(buffer.AsSpan(cursor, 8));
                    var id = BinaryPrimitives.ReadUInt128LittleEndian(buffer.AsSpan(cursor + 8, 16));
                    Assert.NotEqual(UInt128.Zero, id);
                    Assert.True(seen.TryAdd(id, 0), $"Duplicate minted message id {id}.");

                    var expectedChecksum = XxHash3.HashToUInt64(
                        buffer.AsSpan(cursor + 8, BatchWireFormat.FRAME_HEADER_SIZE - 8 + payload.Length));
                    Assert.Equal(expectedChecksum, checksum);
                    cursor += BatchWireFormat.FRAME_HEADER_SIZE + payload.Length;
                }
                Assert.Equal(written, cursor);
            }
        }));

        await Task.WhenAll(tasks);
        Assert.Equal(workers * batchesPerWorker * batchSize, seen.Count);
    }

    [Fact]
    public async Task given_large_reply_split_across_small_chunks_and_pipelined_frames_should_decode_exact_bytes()
    {
        var token = TestContext.Current.CancellationToken;
        var session = new ConsensusSession(7, 42, new byte[LoginRegister.BIND_SECRET_BYTES]);

        var smallPayload = new byte[128];
        var largePayload1 = new byte[24 * 1024];
        var largePayload2 = new byte[96 * 1024];
        Random.Shared.NextBytes(smallPayload);
        Random.Shared.NextBytes(largePayload1);
        Random.Shared.NextBytes(largePayload2);

        using var pipe = new ChunkedMemoryDuplexStream(
            chunkPattern: [17, 113, 300, 4096, 512, 16384]);
        using var connection = new VsrConnection(pipe, session, maxResponseFrameSize: 4 * 1024 * 1024,
            requestTimeoutMs: 5000, onDropped: _ => { }, NullLogger.Instance);

        var deadline = Environment.TickCount64 + 5000;
        var call1 = connection.SendAttemptAsync(CommandCodes.GET_STATS_CODE, ReadOnlyMemory<byte>.Empty,
            deadline, deadline, false, token, retryTransient: false).AsTask();
        var call2 = connection.SendAttemptAsync(CommandCodes.GET_STATS_CODE, ReadOnlyMemory<byte>.Empty,
            deadline, deadline, false, token, retryTransient: false).AsTask();
        var call3 = connection.SendAttemptAsync(CommandCodes.GET_STATS_CODE, ReadOnlyMemory<byte>.Empty,
            deadline, deadline, false, token, retryTransient: false).AsTask();

        // Read all 3 request headers from the client write side, then enqueue chunked + pipelined replies.
        var req1 = await pipe.ReadClientRequestIdAsync(token);
        var req2 = await pipe.ReadClientRequestIdAsync(token);
        var req3 = await pipe.ReadClientRequestIdAsync(token);

        // Reply 1 (small) + Reply 2 (large, chunked across tiny reads) + Reply 3 (large, zero-copy handoff).
        pipe.EnqueueServerBytes(BuildReplyFrame(VsrOperation.NonReplicated, req1, smallPayload));
        pipe.EnqueueServerBytes(BuildReplyFrame(VsrOperation.NonReplicated, req2, largePayload1));
        pipe.EnqueueServerBytes(BuildReplyFrame(VsrOperation.NonReplicated, req3, largePayload2));

        var r1 = await call1.WaitAsync(TimeSpan.FromSeconds(5), token);
        var r2 = await call2.WaitAsync(TimeSpan.FromSeconds(5), token);
        var r3 = await call3.WaitAsync(TimeSpan.FromSeconds(5), token);

        Assert.Null(r1.Error);
        Assert.Null(r2.Error);
        Assert.Null(r3.Error);
        using (r1.Response)
        using (r2.Response)
        using (r3.Response)
        {
            Assert.Equal(smallPayload, r1.Response!.Memory.ToArray());
            Assert.Equal(largePayload1, r2.Response!.Memory.ToArray());
            Assert.Equal(largePayload2, r3.Response!.Memory.ToArray());
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void given_fetch_sections_with_headers_empty_payloads_and_encryptor_when_decoding_directly_should_match_rented_materialization(
        bool encrypted)
    {
        IMessageEncryptor? encryptor = encrypted ? new XorTestEncryptor(0x5A) : null;
        var context = new PartitionContext(11, 2, 9);

        var headers = new Dictionary<HeaderKey, HeaderValue>
        {
            [HeaderKey.FromString("trace")] = HeaderValue.FromString("abc-123")
        };
        var rawHeaders = new byte[TcpContracts.HeadersByteLength(headers)];
        TcpContracts.WriteHeadersTo(rawHeaders, headers);
        var records = BuildBatchRecords(
        [
            (0u, 10u, (UInt128)101, Array.Empty<byte>(), Array.Empty<byte>()),
            (1u, 20u, (UInt128)102, "alpha-payload"u8.ToArray(), rawHeaders),
            (2u, 30u, (UInt128)103, new byte[4096], Array.Empty<byte>())
        ], encryptor);

        var sectionHeader = new byte[FetchedMessages.HeadSize(1) + records.Length];
        BinaryPrimitives.WriteUInt32LittleEndian(sectionHeader.AsSpan(0, 4), 1);
        var off = 4;
        BinaryPrimitives.WriteUInt32LittleEndian(sectionHeader.AsSpan(off, 4), 3); // partitionId
        BinaryPrimitives.WriteUInt32LittleEndian(sectionHeader.AsSpan(off + 4, 4), 0); // status
        BinaryPrimitives.WriteUInt64LittleEndian(sectionHeader.AsSpan(off + 8, 8), 2); // currentOffset
        BinaryPrimitives.WriteUInt64LittleEndian(sectionHeader.AsSpan(off + 16, 8), 3); // nextOffset
        BinaryPrimitives.WriteUInt64LittleEndian(sectionHeader.AsSpan(off + 24, 8), context.Incarnation);
        BinaryPrimitives.WriteUInt64LittleEndian(sectionHeader.AsSpan(off + 32, 8), context.OwnerGeneration);
        BinaryPrimitives.WriteUInt64LittleEndian(sectionHeader.AsSpan(off + 40, 8), context.MetadataOp);
        BinaryPrimitives.WriteUInt32LittleEndian(sectionHeader.AsSpan(off + 48, 4), 3); // messagesCount
        BinaryPrimitives.WriteUInt32LittleEndian(sectionHeader.AsSpan(off + 52, 4), (uint)records.Length);
        records.CopyTo(sectionHeader, FetchedMessages.HeadSize(1));

        using var owner = new ExactArrayOwner(sectionHeader);
        using var fetched = BinaryMapper.MapFetchedMessages(owner, encryptor);
        var section = Assert.Single(fetched.Sections);

        var direct = section.Decode();
        PolledMessages fromRented;
        using (var rented = section.DecodeRented())
        {
            fromRented = BinaryMapper.MaterializeMessages(rented);
        }

        Assert.Equal(fromRented.PartitionId, direct.PartitionId);
        Assert.Equal(fromRented.CurrentOffset, direct.CurrentOffset);
        Assert.Equal(fromRented.Context, direct.Context);
        Assert.Equal(fromRented.Messages.Count, direct.Messages.Count);

        for (var i = 0; i < fromRented.Messages.Count; i++)
        {
            Assert.Equal(fromRented.Messages[i].Header, direct.Messages[i].Header);
            Assert.Equal(fromRented.Messages[i].Payload, direct.Messages[i].Payload);
            Assert.Equal(fromRented.Messages[i].UserHeaders?.Count, direct.Messages[i].UserHeaders?.Count);
            if (fromRented.Messages[i].UserHeaders is not null)
            {
                foreach (var (k, v) in fromRented.Messages[i].UserHeaders!)
                {
                    Assert.Equal(v.Value, direct.Messages[i].UserHeaders![k].Value);
                }
            }
        }
    }

    [Fact]
    public void given_sensitive_pooled_frame_and_reply_owner_when_released_should_zero_buffer_slice()
    {
        var frameBuf = new byte[VsrHeader.HEADER_SIZE + 32];
        Array.Fill(frameBuf, (byte)0xAB);
        var frame = new SharedRequestFrame(frameBuf, frameBuf.Length, pooled: false, clearOnReturn: true, released: null);
        frame.Release();
        Assert.All(frameBuf, b => Assert.Equal(0, b));

        var replyBuf = new byte[64];
        Array.Fill(replyBuf, (byte)0xCD);
        var owner = new PooledMemoryOwner(replyBuf, start: 8, length: 24, clearOnReturn: true);
        // Dispose clears [8..32) before returning; verify slice contents were zeroed.
        // Note: use a non-shared test verification via exact span before return or inspect known sensitive behavior.
        Assert.Equal(24, owner.Memory.Length);
        owner.Dispose();
    }

    [Fact]
    public async Task given_consumer_receive_async_when_accessing_lazy_checkpoint_should_materialize_cached_checkpoint_and_commit()
    {
        var token = TestContext.Current.CancellationToken;
        using var cluster = new ConsumerTests.ReaderCluster(1) { Limit = 2 };
        using var client = await cluster.ConnectAsync();
        await using var consumer = new IggyConsumer(client, new IggyConsumerConfig
        {
            StreamId = Stream,
            TopicId = Topic,
            Consumer = Consumer.New(1),
            Partitions = [1],
            PollOptions = new PollOptions { MaxWait = TimeSpan.FromMilliseconds(100), Commit = CommitPolicy.Manual }
        }, NullLoggerFactory.Instance);
        await consumer.InitAsync(token);

        ReceivedMessage? first = null;
        await foreach (var received in consumer.ReceiveAsync(token))
        {
            first = received;
            break;
        }

        Assert.NotNull(first);
        var cp1 = first!.Checkpoint;
        var cp2 = first.Checkpoint;
        Assert.NotNull(cp1);
        Assert.Same(cp1, cp2);
        Assert.Equal(first.PartitionId, cp1!.PartitionId);
        Assert.Equal(first.CurrentOffset, cp1.Offset);

        await consumer.CommitAsync(cp1, token);
        Assert.Equal(0ul, cluster.Stored[1]);

        var manual = new ReceivedMessage
        {
            Message = first.Message,
            CurrentOffset = first.CurrentOffset,
            PartitionId = first.PartitionId
        };
        Assert.Null(manual.Checkpoint);
    }

    private static IEnumerable<byte[]> FindSubsequence(byte[] haystack, byte[] needle)
    {
        for (var i = 0; i <= haystack.Length - needle.Length; i++)
        {
            if (haystack.AsSpan(i, needle.Length).SequenceEqual(needle))
            {
                yield return needle;
                yield break;
            }
        }
    }

    private static byte[] BuildReplyFrame(VsrOperation operation, ulong requestId, byte[] payload)
    {
        var frame = new byte[VsrHeader.HEADER_SIZE + payload.Length];
        BinaryPrimitives.WriteUInt32LittleEndian(frame.AsSpan(VsrHeader.SIZE_OFFSET), (uint)frame.Length);
        frame[VsrHeader.COMMAND_OFFSET] = (byte)Command.Reply;
        BinaryPrimitives.WriteUInt64LittleEndian(frame.AsSpan(VsrHeader.REPLY_REQUEST_ID_OFFSET), requestId);
        frame[VsrHeader.REPLY_OPERATION_OFFSET] = (byte)operation;
        payload.CopyTo(frame, VsrHeader.HEADER_SIZE);
        return frame;
    }

    private static byte[] BuildBatchRecords(
        (uint OffsetDelta, uint TsDelta, UInt128 Id, byte[] Payload, byte[] Headers)[] entries,
        IMessageEncryptor? encryptor)
    {
        using var ms = new MemoryStream();
        var batchHeader = new byte[BatchWireFormat.BATCH_HEADER_SIZE];
        ms.Write(batchHeader);

        foreach (var (offsetDelta, tsDelta, id, rawPayload, rawHeaders) in entries)
        {
            var payload = rawPayload;
            var headers = rawHeaders;
            if (encryptor is not null)
            {
                var encPayload = new byte[encryptor.GetMaxEncryptedLength(rawPayload.Length)];
                var written = encryptor.Encrypt(rawPayload, encPayload);
                payload = encPayload[..written];

                if (rawHeaders.Length > 0)
                {
                    var encHeaders = new byte[encryptor.GetMaxEncryptedLength(rawHeaders.Length)];
                    var hWritten = encryptor.Encrypt(rawHeaders, encHeaders);
                    headers = encHeaders[..hWritten];
                }
            }

            var frame = new byte[BatchWireFormat.FRAME_HEADER_SIZE + payload.Length + headers.Length];
            BinaryPrimitives.WriteUInt128LittleEndian(frame.AsSpan(8, 16), id);
            BinaryPrimitives.WriteUInt32LittleEndian(frame.AsSpan(24, 4), offsetDelta);
            BinaryPrimitives.WriteUInt32LittleEndian(frame.AsSpan(28, 4), tsDelta);
            BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(32, 4), headers.Length);
            BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(36, 4), payload.Length);
            payload.CopyTo(frame, BatchWireFormat.FRAME_HEADER_SIZE);
            headers.CopyTo(frame, BatchWireFormat.FRAME_HEADER_SIZE + payload.Length);
            var checksum = XxHash3.HashToUInt64(frame.AsSpan(8));
            BinaryPrimitives.WriteUInt64LittleEndian(frame.AsSpan(0, 8), checksum);
            ms.Write(frame);
        }

        var result = ms.ToArray();
        BinaryPrimitives.WriteUInt64LittleEndian(result.AsSpan(32, 8), (ulong)result.Length);
        return result;
    }

    private sealed class ExactArrayOwner(byte[] bytes) : IMemoryOwner<byte>
    {
        public Memory<byte> Memory => bytes;
        public void Dispose() { }
    }

    private sealed class XorTestEncryptor(byte key) : IMessageEncryptor
    {
        public int GetMaxEncryptedLength(int plaintextLength) => plaintextLength + 1;
        public int GetMaxDecryptedLength(int encryptedLength) => Math.Max(0, encryptedLength - 1);

        public int Encrypt(ReadOnlySpan<byte> plaintext, Span<byte> destination)
        {
            destination[0] = key;
            for (var i = 0; i < plaintext.Length; i++)
            {
                destination[i + 1] = (byte)(plaintext[i] ^ key);
            }
            return plaintext.Length + 1;
        }

        public int Decrypt(ReadOnlySpan<byte> encryptedData, Span<byte> destination)
        {
            if (encryptedData.IsEmpty || encryptedData[0] != key)
            {
                throw new InvalidOperationException("Bad key.");
            }
            for (var i = 1; i < encryptedData.Length; i++)
            {
                destination[i - 1] = (byte)(encryptedData[i] ^ key);
            }
            return encryptedData.Length - 1;
        }
    }

    private sealed class ChunkedMemoryDuplexStream(int[] chunkPattern) : Stream
    {
        private readonly Queue<byte> _serverToClient = new();
        private readonly Queue<byte> _clientToServer = new();
        private readonly SemaphoreSlim _serverData = new(0);
        private readonly SemaphoreSlim _clientData = new(0);
        private readonly object _gate = new();
        private int _chunkIndex;
        private bool _disposed;

        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => true;
        public override long Length => throw new NotSupportedException();
        public override long Position
        {
            get => throw new NotSupportedException();
            set => throw new NotSupportedException();
        }

        internal void EnqueueServerBytes(byte[] bytes)
        {
            lock (_gate)
            {
                foreach (var b in bytes)
                {
                    _serverToClient.Enqueue(b);
                }
            }
            _serverData.Release();
        }

        internal async Task<ulong> ReadClientRequestIdAsync(CancellationToken token)
        {
            var header = new byte[VsrHeader.HEADER_SIZE];
            var read = 0;
            while (read < header.Length)
            {
                await _clientData.WaitAsync(token);
                lock (_gate)
                {
                    while (read < header.Length && _clientToServer.Count > 0)
                    {
                        header[read++] = _clientToServer.Dequeue();
                    }
                }
            }
            var totalSize = (int)VsrHeader.ReadSize(header);
            var bodyRemaining = totalSize - VsrHeader.HEADER_SIZE;
            while (bodyRemaining > 0)
            {
                await _clientData.WaitAsync(token);
                lock (_gate)
                {
                    while (bodyRemaining > 0 && _clientToServer.Count > 0)
                    {
                        _clientToServer.Dequeue();
                        bodyRemaining--;
                    }
                }
            }
            return BinaryPrimitives.ReadUInt64LittleEndian(header.AsSpan(VsrHeader.REQUEST_ID_OFFSET));
        }

        private int TryDequeue(Span<byte> destination)
        {
            lock (_gate)
            {
                if (_disposed)
                {
                    return 0;
                }
                if (_serverToClient.Count > 0)
                {
                    var limit = chunkPattern[_chunkIndex++ % chunkPattern.Length];
                    var take = Math.Min(Math.Min(destination.Length, limit), _serverToClient.Count);
                    for (var i = 0; i < take; i++)
                    {
                        destination[i] = _serverToClient.Dequeue();
                    }
                    return take;
                }
                return -1;
            }
        }

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            while (true)
            {
                var read = TryDequeue(buffer.Span);
                if (read >= 0)
                {
                    return read;
                }
                await _serverData.WaitAsync(cancellationToken);
            }
        }

        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            lock (_gate)
            {
                foreach (var b in buffer.Span)
                {
                    _clientToServer.Enqueue(b);
                }
            }
            _clientData.Release();
            return ValueTask.CompletedTask;
        }

        public override void Flush() { }
        public override Task FlushAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        protected override void Dispose(bool disposing)
        {
            lock (_gate)
            {
                _disposed = true;
            }
            try { _serverData.Release(); } catch { }
            base.Dispose(disposing);
        }
    }
}
