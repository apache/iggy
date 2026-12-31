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
using System.Numerics;
using System.Runtime.InteropServices;
using System.Security.Cryptography;

namespace Apache.Iggy.Contracts;

/// <summary>A join secret that stays redacted until explicitly exported for the joining node.</summary>
public sealed class JoinGrantSecret
{
    private readonly byte[] _bytes = RandomNumberGenerator.GetBytes(32);

    internal JoinGrantSecret() { }

    internal ReadOnlySpan<byte> Bytes => _bytes;

    /// <summary>Exports the secret as 64 lowercase hexadecimal digits.</summary>
    public string ExposeHex() => Convert.ToHexString(_bytes).ToLowerInvariant();

    /// <inheritdoc />
    public override string ToString() => "JoinGrantSecret(<redacted>)";
}

/// <summary>Creates a join secret for the joining node and a verifier for the admission request.</summary>
public static class JoinGrant
{
    private const uint ChunkStart = 1;
    private const uint ChunkEnd = 2;
    private const uint Root = 8;
    private const uint DeriveKeyContext = 32;
    private const uint DeriveKeyMaterial = 64;
    private static ReadOnlySpan<uint> Iv =>
        [0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19];

    /// <summary>Generates the 32 random bytes to provide to the joining node.</summary>
    public static JoinGrantSecret GenerateSecret() => new();

    /// <summary>Derives a lowercase hex verifier without exporting the secret.</summary>
    public static string DeriveJoinGrantVerifier(UInt128 clusterId, JoinGrantSecret secret)
    {
        ArgumentNullException.ThrowIfNull(secret);
        return DeriveJoinGrantVerifier(clusterId, secret.Bytes);
    }

    /// <summary>Derives a lowercase hex verifier for one cluster from a 32-byte secret.</summary>
    public static string DeriveJoinGrantVerifier(UInt128 clusterId, ReadOnlySpan<byte> secret)
    {
        if (secret.Length != 32)
        {
            throw new ArgumentException("A join secret must contain 32 bytes.", nameof(secret));
        }

        Span<uint> key = stackalloc uint[8];
        Compress(Iv, "apache.iggy join grant v1"u8, DeriveKeyContext, key);
        Span<byte> material = stackalloc byte[48];
        BinaryPrimitives.WriteUInt128LittleEndian(material, clusterId);
        secret.CopyTo(material[16..]);
        Span<uint> output = stackalloc uint[8];
        Compress(key, material, DeriveKeyMaterial, output);
        CryptographicOperations.ZeroMemory(material);
        Span<byte> verifier = stackalloc byte[32];
        for (var index = 0; index < output.Length; index++)
        {
            BinaryPrimitives.WriteUInt32LittleEndian(verifier[(index * 4)..], output[index]);
        }
        return Convert.ToHexString(verifier).ToLowerInvariant();
    }

    private static void Compress(ReadOnlySpan<uint> key, ReadOnlySpan<byte> input, uint mode, Span<uint> result)
    {
        ReadOnlySpan<byte> permutation = [2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8];
        Span<byte> block = stackalloc byte[64];
        block.Clear();
        input.CopyTo(block);
        Span<uint> message = stackalloc uint[16];
        Span<uint> next = stackalloc uint[16];
        Span<uint> state = stackalloc uint[16];
        key.CopyTo(state);
        Iv[..4].CopyTo(state[8..]);
        state[12] = state[13] = 0;
        state[14] = (uint)input.Length;
        state[15] = mode | ChunkStart | ChunkEnd | Root;
        for (var index = 0; index < message.Length; index++)
        {
            message[index] = BinaryPrimitives.ReadUInt32LittleEndian(block[(index * 4)..]);
        }
        for (var round = 0; round < 7; round++)
        {
            Mix(state, 0, 4, 8, 12, message[0], message[1]);
            Mix(state, 1, 5, 9, 13, message[2], message[3]);
            Mix(state, 2, 6, 10, 14, message[4], message[5]);
            Mix(state, 3, 7, 11, 15, message[6], message[7]);
            Mix(state, 0, 5, 10, 15, message[8], message[9]);
            Mix(state, 1, 6, 11, 12, message[10], message[11]);
            Mix(state, 2, 7, 8, 13, message[12], message[13]);
            Mix(state, 3, 4, 9, 14, message[14], message[15]);
            for (var index = 0; index < next.Length; index++)
            {
                next[index] = message[permutation[index]];
            }
            next.CopyTo(message);
        }
        for (var index = 0; index < result.Length; index++)
        {
            result[index] = state[index] ^ state[index + 8];
        }
        CryptographicOperations.ZeroMemory(block);
        CryptographicOperations.ZeroMemory(MemoryMarshal.AsBytes(message));
        CryptographicOperations.ZeroMemory(MemoryMarshal.AsBytes(next));
        CryptographicOperations.ZeroMemory(MemoryMarshal.AsBytes(state));
    }

    private static void Mix(Span<uint> state, int a, int b, int c, int d, uint x, uint y)
    {
        unchecked
        {
            state[a] += state[b] + x;
            state[d] = BitOperations.RotateRight(state[d] ^ state[a], 16);
            state[c] += state[d];
            state[b] = BitOperations.RotateRight(state[b] ^ state[c], 12);
            state[a] += state[b] + y;
            state[d] = BitOperations.RotateRight(state[d] ^ state[a], 8);
            state[c] += state[d];
            state[b] = BitOperations.RotateRight(state[b] ^ state[c], 7);
        }
    }
}
