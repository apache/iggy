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

namespace Apache.Iggy.Consumers;

/// <summary>
///     Builds an <see cref="IggyGeoConsumer" />. Create one with <see cref="IggyConsumerBuilder.WithShadows" />.
/// </summary>
public sealed class IggyGeoConsumerBuilder
{
    /// <summary>The longest period of a timer.</summary>
    private static readonly TimeSpan MaxDiscoveryInterval = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    private readonly IggyConsumerBuilder _builder;
    private TimeSpan _discoveryInterval = TimeSpan.FromSeconds(5);
    private Func<GeoConsumerErrorEventArgs, Task>? _onError;
    private GeoSources _sources = GeoSources.Both;

    internal IggyGeoConsumerBuilder(IggyConsumerBuilder builder)
    {
        _builder = builder;
    }

    /// <summary>
    ///     The topics to read, <see cref="GeoSources.Both" /> by default.
    /// </summary>
    public IggyGeoConsumerBuilder WithSources(GeoSources sources)
    {
        _sources = sources;
        return this;
    }

    /// <summary>
    ///     How often the consumer looks for shadow topics that appeared or went away, five seconds by default.
    /// </summary>
    public IggyGeoConsumerBuilder WithDiscoveryInterval(TimeSpan interval)
    {
        _discoveryInterval = interval;
        return this;
    }

    /// <summary>
    ///     Sets the handler of the errors that end no receive loop, see
    ///     <see cref="IggyGeoConsumer.SubscribeToErrorEvents" />. It replaces the one of
    ///     <see cref="IggyConsumerBuilder.SubscribeOnPollingError" />.
    /// </summary>
    public IggyGeoConsumerBuilder SubscribeOnError(Func<GeoConsumerErrorEventArgs, Task> handler)
    {
        _onError = handler;
        return this;
    }

    /// <summary>Builds the consumer. <see cref="IggyGeoConsumer.InitAsync" /> starts it.</summary>
    /// <exception cref="InvalidOperationException">
    ///     The configuration is invalid, the consumer is standalone or its group has no name, the sources are unknown,
    ///     the discovery interval is below one millisecond or too long for a timer, or the start is the continuation
    ///     of one partition.
    /// </exception>
    public IggyGeoConsumer Build()
    {
        if (!Enum.IsDefined(_sources))
        {
            throw new InvalidOperationException($"Unknown sources {_sources}.");
        }

        if (_discoveryInterval < TimeSpan.FromMilliseconds(1) || _discoveryInterval > MaxDiscoveryInterval)
        {
            throw new InvalidOperationException("The discovery interval must be at least one millisecond and fit a timer.");
        }

        return _builder.BuildGeo(_sources, _discoveryInterval, _onError);
    }
}
