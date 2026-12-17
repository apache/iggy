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

using Apache.Iggy.Exceptions;
using Apache.Iggy.IggyClient;
using Moq;

namespace Apache.Iggy.Tests.ClientTests;

/// <summary>
///     An application can implement <see cref="IIggyClient" /> itself. It keeps building when the SDK adds a member with
///     a default implementation.
/// </summary>
public sealed class InterfaceDefaultsTests
{
    [Fact]
    public async Task DisconnectAsync_WithoutAnImplementation_ShouldReportItAsUnavailable()
    {
        var client = new Mock<IIggyClient> { CallBase = true };

        await Assert.ThrowsAsync<FeatureUnavailableException>(() => client.Object.DisconnectAsync());
    }

    [Fact]
    public async Task GetClusterIdentityAsync_WithoutAnImplementation_ShouldReportItAsUnavailable()
    {
        var client = new Mock<IIggyClient> { CallBase = true };

        await Assert.ThrowsAsync<FeatureUnavailableException>(() =>
            client.Object.GetClusterIdentityAsync(TestContext.Current.CancellationToken));
    }
}
