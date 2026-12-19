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

/// <summary>The topics of a geo topic that an <see cref="IggyGeoConsumer" /> reads.</summary>
public enum GeoSources
{
    /// <summary>The topic in this cluster and each of its shadow topics.</summary>
    Both,

    /// <summary>Only the messages written in this datacenter.</summary>
    LocalOnly,

    /// <summary>Only the messages written in the other datacenters.</summary>
    ShadowsOnly
}

/// <summary>
///     Where a message of an <see cref="IggyGeoConsumer" /> was written: the topic in this cluster, which the default
///     value names, or the shadow topic that serves the log of another datacenter.
/// </summary>
public readonly record struct GeoOrigin
{
    /// <summary>The topic in this cluster.</summary>
    public static GeoOrigin Local => default;

    /// <summary>
    ///     The <c>shadow_origin</c> of the shadow stream. Null for the topic in this cluster, because a client cannot
    ///     read the origin of its cluster.
    /// </summary>
    public string? Name { get; private init; }

    /// <summary>Whether the message was written in this cluster.</summary>
    public bool IsLocal => Name is null;

    /// <summary>Whether the message comes from a shadow topic.</summary>
    public bool IsShadow => Name is not null;

    internal static GeoOrigin Shadow(string name)
    {
        return new GeoOrigin { Name = name };
    }

    /// <summary>The name of the origin, or <c>local</c>.</summary>
    public override string ToString()
    {
        return Name ?? "local";
    }
}
