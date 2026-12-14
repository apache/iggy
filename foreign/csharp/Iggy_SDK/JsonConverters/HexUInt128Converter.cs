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

namespace Apache.Iggy.JsonConverters;

/// <summary>
///     A 128-bit value as the server writes it in JSON: 32 lowercase hex characters, which no JSON number reader
///     rounds.
/// </summary>
internal sealed class HexUInt128Converter : JsonConverter<UInt128>
{
    private const int HEX_LENGTH = 32;

    public override UInt128 Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        var text = reader.TokenType == JsonTokenType.String ? reader.GetString() : null;
        var canonical = text is { Length: HEX_LENGTH }
                        && text.All(character => char.IsAsciiDigit(character) || character is >= 'a' and <= 'f');
        return canonical
            ? UInt128.Parse(text!, NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture)
            : throw new JsonException($"A 128-bit value must be {HEX_LENGTH} lowercase hex characters.");
    }

    public override void Write(Utf8JsonWriter writer, UInt128 value, JsonSerializerOptions options)
    {
        writer.WriteStringValue(value.ToString("x32", CultureInfo.InvariantCulture));
    }
}
