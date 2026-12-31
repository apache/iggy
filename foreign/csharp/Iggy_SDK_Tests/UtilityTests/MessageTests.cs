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

using Apache.Iggy.Extensions;
using Apache.Iggy.Messages;

namespace Apache.Iggy.Tests.UtilityTests;

public class MessageTests
{
    [Fact]
    public void Constructor_SetsTheCurrentTimeAsTheOriginTimestamp()
    {
        var before = DateTimeOffsetUtils.ToUnixTimeMicroSeconds(DateTimeOffset.UtcNow);

        var message = new Message(Guid.NewGuid(), "payload"u8.ToArray());

        Assert.InRange(message.Header.OriginTimestamp, before,
            DateTimeOffsetUtils.ToUnixTimeMicroSeconds(DateTimeOffset.UtcNow));
    }

    [Fact]
    public void RentedBatch_SetsTheCurrentTimeAsTheOriginTimestamp()
    {
        var before = DateTimeOffsetUtils.ToUnixTimeMicroSeconds(DateTimeOffset.UtcNow);
        using var builder = new RentedMessageBatchBuilder();
        builder.Add("payload"u8);

        using var batch = builder.Build();

        Assert.InRange(batch.Messages[0].Header.OriginTimestamp, before,
            DateTimeOffsetUtils.ToUnixTimeMicroSeconds(DateTimeOffset.UtcNow));
    }
}
