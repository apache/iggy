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

using System.Collections.Concurrent;

namespace Apache.Iggy.Utils;

/// <summary>
///     Bounded pool of resettable <see cref="CancellationTokenSource" /> instances to avoid per-request timer and
///     cancellation allocations on hot TCP paths.
/// </summary>
internal static class CancellationSourcePool
{
    private const int MaxPooled = 64;
    private static readonly ConcurrentBag<CancellationTokenSource> Pool = new();
    private static int _count;

    internal static CancellationTokenSource Rent(int millisecondsDelay)
    {
        if (Pool.TryTake(out var cts))
        {
            Interlocked.Decrement(ref _count);
            cts.CancelAfter(millisecondsDelay);
            return cts;
        }

        cts = new CancellationTokenSource();
        cts.CancelAfter(millisecondsDelay);
        return cts;
    }

    internal static void Return(CancellationTokenSource cts)
    {
        if (cts.TryReset())
        {
            if (Interlocked.Increment(ref _count) <= MaxPooled)
            {
                Pool.Add(cts);
                return;
            }

            Interlocked.Decrement(ref _count);
        }

        cts.Dispose();
    }
}
