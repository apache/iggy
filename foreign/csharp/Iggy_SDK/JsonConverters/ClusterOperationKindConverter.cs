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

using System.Text.Json;
using System.Text.Json.Serialization;
using Apache.Iggy.Contracts;

namespace Apache.Iggy.JsonConverters;

/// <summary>HTTP reports every operation without protocol negotiation, so a newer kind reads as unknown.</summary>
internal sealed class ClusterOperationKindConverter : JsonConverter<ClusterOperationKind>
{
    public override ClusterOperationKind Read(ref Utf8JsonReader reader, Type typeToConvert,
        JsonSerializerOptions options)
    {
        if (reader.TokenType != JsonTokenType.String)
        {
            throw new JsonException("Invalid cluster operation kind.");
        }
        return SnakeCaseNames<ClusterOperationKind>.TryParse(reader.GetString()!, out var kind)
            ? kind
            : ClusterOperationKind.Unknown;
    }

    public override void Write(Utf8JsonWriter writer, ClusterOperationKind value, JsonSerializerOptions options)
    {
        writer.WriteStringValue(SnakeCaseNames<ClusterOperationKind>.Name(value));
    }
}
