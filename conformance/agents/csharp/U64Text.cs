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

using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Apache.Iggy.ConformanceAgent;

/// <summary>
///     A u64 of the agent protocol, as core/conformance/src/wire.rs writes it: decimal text without a sign, padding or
///     leading zeros. JavaScript and PHP round a JSON number above 2^53, so no u64 travels as a number.
/// </summary>
internal static class U64Text
{
    internal static string Format(ulong value)
    {
        return value.ToString(CultureInfo.InvariantCulture);
    }

    internal static ulong Parse(string text)
    {
        var canonical = text.Length > 0 && (text == "0" || text[0] != '0');
        return canonical && ulong.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out var value)
            ? value
            : throw new FormatException($"\"{text}\" is not decimal text of a u64.");
    }

    /// <summary>Decimal text as the protocol writes it, or a number as a test file writes it.</summary>
    internal static ulong Read(ref Utf8JsonReader reader)
    {
        return reader.TokenType switch
        {
            JsonTokenType.String => Parse(reader.GetString()!),
            JsonTokenType.Number => reader.GetUInt64(),
            _ => throw new JsonException("A u64 is decimal text or a number.")
        };
    }

    /// <inheritdoc cref="Read(ref Utf8JsonReader)" />
    internal static ulong Read(JsonElement element)
    {
        return element.ValueKind switch
        {
            JsonValueKind.String => Parse(element.GetString()!),
            JsonValueKind.Number => element.GetUInt64(),
            _ => throw new JsonException($"A u64 is decimal text or a number, got {element.GetRawText()}.")
        };
    }
}

/// <summary>Writes every u64 as decimal text and reads decimal text or a number.</summary>
internal sealed class U64TextConverter : JsonConverter<ulong>
{
    public override ulong Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        return U64Text.Read(ref reader);
    }

    public override void Write(Utf8JsonWriter writer, ulong value, JsonSerializerOptions options)
    {
        writer.WriteStringValue(U64Text.Format(value));
    }
}
