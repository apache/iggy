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
///     An error of one topic of an <see cref="IggyGeoConsumer" />, or of its search for shadow topics. The consumer
///     stays usable after it. <see cref="Exception.InnerException" /> is the error itself, for an error of a read a
///     <see cref="ReadException" />.
/// </summary>
public sealed class GeoReadException : Exception
{
    internal GeoReadException(Exception error) : base($"The geo consumer failed: {error.Message}", error)
    {
    }

    internal GeoReadException(GeoOrigin origin, string stream, Exception error)
        : base($"Stream {stream} of origin {origin}: {error.Message}", error)
    {
        Origin = origin;
        Stream = stream;
    }

    /// <summary>
    ///     The origin of the topic. Null for an error of the consumer itself, such as a listing of the streams that
    ///     failed.
    /// </summary>
    public GeoOrigin? Origin { get; }

    /// <summary>The stream of the topic, null when <see cref="Origin" /> is null.</summary>
    public string? Stream { get; }

    /// <summary>The error of the reader of the topic, or null for another error.</summary>
    public ReadException? ReadError => InnerException as ReadException;
}

/// <summary>The arguments of the error events of an <see cref="IggyGeoConsumer" />.</summary>
public sealed class GeoConsumerErrorEventArgs : ConsumerErrorEventArgs
{
    internal GeoConsumerErrorEventArgs(GeoReadException error) : base(error, error.Message)
    {
        Error = error;
    }

    /// <summary>The error with the origin and the stream of its topic.</summary>
    public GeoReadException Error { get; }
}
