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

using System.Diagnostics.CodeAnalysis;
using Apache.Iggy.Contracts;

namespace Apache.Iggy.Consumers;

public partial class IggyConsumer : IGeoLogConsumer
{
    async Task<bool> IGeoLogConsumer.HoldAsync(CancellationToken token)
    {
        return await NextBatchAsync(token, true) is not null;
    }

    bool IGeoLogConsumer.TryTakeHeld(GeoOrigin origin, object log, [NotNullWhen(true)] out GeoReceivedMessage? message)
    {
        message = null;
        if (IsDisposed || Volatile.Read(ref _currentBatch) is not { } batch || !CanDeliver(batch))
        {
            return false;
        }

        var index = _nextMessageIndex++;
        var response = batch.Messages[index];
        var checkpoint = batch.CheckpointAt(index)!;
        if (!Reader.TryDeliverMessage(checkpoint, index == batch.Messages.Count - 1))
        {
            return false;
        }
        message = new GeoReceivedMessage
        {
            Origin = origin,
            Message = response,
            CurrentOffset = response.Header.Offset,
            PartitionId = batch.PartitionId,
            Context = batch.Context,
            Checkpoint = new GeoCheckpoint(origin, log, checkpoint)
        };
        return true;
    }

    void IGeoLogConsumer.CountProcessed()
    {
        CountProcessed();
    }
}
