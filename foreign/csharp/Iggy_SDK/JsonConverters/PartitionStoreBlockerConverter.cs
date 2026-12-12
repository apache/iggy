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

internal sealed class PartitionStoreBlockerConverter : JsonConverter<PartitionStoreBlocker>
{
    public override PartitionStoreBlocker Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        if (reader.TokenType == JsonTokenType.String && reader.ValueTextEquals("unverified_root"))
        {
            return new PartitionStoreBlocker(null);
        }
        using var document = JsonDocument.ParseValue(ref reader);
        var root = document.RootElement;
        if (root.ValueKind == JsonValueKind.Object && root.TryGetProperty("unreadable_segment", out var segment)
            && segment.ValueKind == JsonValueKind.Object && segment.TryGetProperty("start_offset", out var offset))
        {
            return new PartitionStoreBlocker(offset.Deserialize<ulong>(options));
        }
        throw new JsonException("Invalid partition store blocker.");
    }

    public override void Write(Utf8JsonWriter writer, PartitionStoreBlocker value, JsonSerializerOptions options)
    {
        if (value.StartOffset is { } start)
        {
            JsonSerializer.Serialize(writer, new { unreadable_segment = new { start_offset = start } }, options);
        }
        else
        {
            writer.WriteStringValue("unverified_root");
        }
    }
}
