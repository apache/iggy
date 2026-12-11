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

using System.Text.Json.Serialization;
using Apache.Iggy.JsonConverters;

namespace Apache.Iggy.Contracts;

/// <summary>
///     What tells one cluster apart from every other one, as any of its nodes reports it.
/// </summary>
/// <remarks>
///     A caller that was given an address and a name checks them against this answer before it trusts the cluster
///     behind the address.
/// </remarks>
public sealed class ClusterIdentity
{
    /// <summary>The <c>cluster.name</c> of the answering node.</summary>
    public required string Name { get; init; }

    /// <summary>The <c>[geo] origin</c> of the answering node, null when it sets none.</summary>
    public string? GeoOrigin { get; init; }

    /// <summary>
    ///     The id of the cluster, the one value that two clusters with the same names cannot share. Null until the
    ///     first metadata operation of the cluster committed.
    /// </summary>
    /// <remarks>
    ///     It is the <see cref="MetadataChanges.LogId" /> of the cluster. The server prints it, and JSON carries it,
    ///     as 32 lowercase hex characters: <c>ClusterUid.Value.ToString("x32")</c>.
    /// </remarks>
    [JsonConverter(typeof(HexUInt128Converter))]
    public UInt128? ClusterUid { get; init; }
}
