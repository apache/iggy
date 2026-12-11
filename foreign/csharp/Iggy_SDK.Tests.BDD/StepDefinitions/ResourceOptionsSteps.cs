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

using Apache.Iggy.Contracts;
using Apache.Iggy.Contracts.Auth;
using Reqnroll;
using Shouldly;
using TestContext = Apache.Iggy.Tests.BDD.Context.TestContext;

namespace Apache.Iggy.Tests.BDD.StepDefinitions;

[Binding]
public sealed class ResourceOptionsSteps
{
    private readonly TestContext _context;
    private uint? _streamId;
    private byte[]? _streamKey;

    public ResourceOptionsSteps(TestContext context)
    {
        _context = context;
    }

    // Features share one server, and this runs before the default-order hook disposes the client.
    [AfterScenario(Order = 0)]
    public async Task DeleteCreatedResources()
    {
        if (_streamId is { } streamId)
        {
            await _context.IggyClient.DeleteStreamAsync(Identifier.Numeric(streamId));
        }
    }

    [When("I create a stream named {string} with an encryption key of 32 bytes valued {int}")]
    public async Task CreateKeyedStream(string name, int value)
    {
        _streamKey = Enumerable.Repeat((byte)value, 32).ToArray();
        _context.LastStreamKey = _streamKey;
        _context.CreatedStream = await _context.IggyClient.CreateStreamAsync(name,
            new StreamOptions { EncryptionKey = _streamKey });
        _context.CreatedStream.ShouldNotBeNull();
        _streamId = _context.CreatedStream.Id;
    }

    [When("I create a stream named {string} without an encryption key")]
    public async Task CreateKeylessStream(string name)
    {
        _context.CreatedStream = await _context.IggyClient.CreateStreamAsync(name);
        _context.CreatedStream.ShouldNotBeNull();
        _streamId = _context.CreatedStream.Id;
    }

    [When("I create a topic named {string} with {int} partition in the stream")]
    public async Task CreateTopic(string name, int partitions)
    {
        _context.CreatedTopic = await _context.IggyClient.CreateTopicAsync(StreamId(), name, (uint)partitions);
        _context.CreatedTopic.ShouldNotBeNull();
    }

    [When("I delete the stream")]
    public async Task DeleteStream()
    {
        await _context.IggyClient.DeleteStreamAsync(StreamId());
        _streamId = null;
    }

    [When("I rename the stream to {string}")]
    public Task RenameStream(string name) =>
        _context.IggyClient.UpdateStreamAsync(StreamId(), new StreamUpdate { Name = name });

    private Identifier StreamId()
    {
        _streamId.ShouldNotBeNull();
        return Identifier.Numeric(_streamId.Value);
    }
}
