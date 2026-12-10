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

//! Turns message payloads and user headers into readable text.

use std::fmt;
use std::str::FromStr;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::de::IgnoredAny;

use crate::format;
use crate::models::{HeaderField, UserHeaders};

/// How deep the JSON decoder writes arrays and objects, counting those in
/// documents it expands from strings. The writer recurses once per level,
/// and `serde_json` checks the payload without a depth limit, so this keeps a
/// deeply nested payload from exhausting the stack. It matches the limit
/// `serde_json` sets when it parses into a value.
pub const MAX_JSON_DEPTH: usize = 128;

/// The whitespace JSON allows between tokens.
const JSON_SPACE: [char; 4] = [' ', '\t', '\n', '\r'];

/// How to read a payload, chosen in the message inspector. A `codec` user
/// header naming one of these preselects it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decoder {
    String,
    Json,
    Xml,
}

impl Decoder {
    pub const ALL: [Self; 3] = [Self::String, Self::Json, Self::Xml];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::String => "string",
            Self::Json => "json",
            Self::Xml => "xml",
        }
    }

    /// Decodes the payload, keeping at most `limit` bytes of the text. The
    /// string decoder shows a payload that is not UTF-8 as hex, as the
    /// message list does, instead of replacing the bytes it cannot read.
    pub fn decode(self, payload: &[u8], limit: Option<usize>) -> Result<Decoded, DecodeError> {
        let text = match std::str::from_utf8(payload) {
            Ok(text) => text,
            Err(_) if self == Self::String => return Ok(Decoded::hex(payload, limit)),
            Err(_) => return Err(DecodeError::NotUtf8(self)),
        };
        let invalid = |reason: String| DecodeError::Invalid {
            decoder: self,
            reason,
        };
        match self {
            Self::String => Ok(Decoded::cut(text, limit)),
            // A byte order mark is not JSON, but browsers drop it when they
            // read text, so the Svelte UI accepted it.
            Self::Json => {
                let text = text.strip_prefix('\u{feff}').unwrap_or(text);
                // Checked first, so errors keep serde_json's line and column
                // and the writer only meets well-formed input.
                let _: IgnoredAny =
                    serde_json::from_str(text).map_err(|error| invalid(error.to_string()))?;
                pretty_json(text, MAX_JSON_DEPTH, limit.unwrap_or(usize::MAX))
                    .ok_or(DecodeError::TooDeep)
            }
            // A DTD stays refused, because entity expansion can blow up a
            // small payload. The reason then says so.
            Self::Xml => roxmltree::Document::parse(text)
                .map(|_| Decoded::cut(text, limit))
                .map_err(|error| invalid(error.to_string())),
        }
    }
}

/// Decoded payload text, cut to a display limit when it is longer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decoded {
    pub text: String,
    /// The length of the whole text, in bytes.
    pub total_len: usize,
}

impl Decoded {
    pub const fn is_cut(&self) -> bool {
        self.text.len() < self.total_len
    }

    fn cut(text: &str, limit: Option<usize>) -> Self {
        let end = limit.map_or(text.len(), |limit| text.floor_char_boundary(limit));
        Self {
            text: text[..end].to_owned(),
            total_len: text.len(),
        }
    }

    /// Formats only the bytes that fit the limit, because the hex of a large
    /// payload is three times its size.
    fn hex(bytes: &[u8], limit: Option<usize>) -> Self {
        // Each byte takes two digits and a space, except the last.
        let shown = limit.map_or(bytes.len(), |limit| bytes.len().min((limit + 1) / 3));
        Self {
            text: format::hex(&bytes[..shown]),
            total_len: (bytes.len() * 3).saturating_sub(1),
        }
    }
}

impl FromStr for Decoder {
    type Err = UnknownDecoder;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|decoder| decoder.as_str().eq_ignore_ascii_case(name.trim()))
            .ok_or_else(|| UnknownDecoder(name.to_owned()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DecodeError {
    #[error("the payload is not UTF-8 text, so it is not valid {}", .0.as_str().to_uppercase())]
    NotUtf8(Decoder),
    #[error("the payload is not valid {}: {reason}", .decoder.as_str().to_uppercase())]
    Invalid { decoder: Decoder, reason: String },
    #[error("the payload nests deeper than {MAX_JSON_DEPTH} levels, so it cannot be shown as JSON")]
    TooDeep,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("no decoder named {0}")]
pub struct UnknownDecoder(String);

impl UserHeaders {
    /// The decoder a `codec` user header asks for, if there is one. Only a
    /// string key counts: the server sorts headers by kind first, so a raw
    /// key holding the same bytes would otherwise come first.
    pub fn codec(&self) -> Option<String> {
        let Self::Entries(entries) = self else {
            return None;
        };
        entries
            .iter()
            .find(|entry| {
                entry.key.kind == "string"
                    && entry
                        .key
                        .bytes()
                        .is_some_and(|bytes| bytes.as_slice() == b"codec")
            })
            .map(|entry| entry.value.to_string())
    }
}

impl HeaderField {
    fn bytes(&self) -> Option<Vec<u8>> {
        STANDARD.decode(&self.value).ok()
    }
}

/// One side of a user header, rendered by its kind. Numbers are
/// little-endian, as the server stores them. Raw bytes, and anything that
/// does not match its kind, stay as the server's base64.
impl fmt::Display for HeaderField {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self
            .bytes()
            .and_then(|bytes| decode_header(&self.kind, &bytes))
        {
            Some(text) => formatter.write_str(&text),
            None => formatter.write_str(&self.value),
        }
    }
}

/// Indents well-formed JSON as `serde_json::to_string_pretty` does, but
/// copies numbers and strings as written: a `serde_json::Value` would round
/// integers past 64 bits and long decimals to the nearest `f64`. Strings that
/// hold a JSON object or array are written as that document, so one stored
/// inside another as text reads as a document. Other strings stay strings, so
/// `"123"` is not turned into a number. Only the first `limit` bytes of the
/// output are kept, and the rest is only counted. `None` when the payload
/// nests deeper than `max_depth`.
fn pretty_json(text: &str, max_depth: usize, limit: usize) -> Option<Decoded> {
    let mut writer = PrettyJson {
        out: String::with_capacity(text.len().min(limit)),
        total_len: 0,
        limit,
        cut: false,
    };
    let _: &str = writer.value(text, 0, max_depth)?;
    Some(Decoded {
        text: writer.out,
        total_len: writer.total_len,
    })
}

struct PrettyJson {
    out: String,
    /// The length of the whole output, kept or not.
    total_len: usize,
    limit: usize,
    /// Set once a piece did not fit, so later pieces do not follow a gap.
    cut: bool,
}

impl PrettyJson {
    /// Writes the value at the start of `rest` and returns the text after it,
    /// or `None` when it nests deeper than `depth_left` levels.
    fn value<'a>(&mut self, rest: &'a str, indent: usize, depth_left: usize) -> Option<&'a str> {
        let rest = rest.trim_start_matches(JSON_SPACE);
        match rest.as_bytes().first()? {
            b'{' => self.container(&rest[1..], '}', indent, depth_left),
            b'[' => self.container(&rest[1..], ']', indent, depth_left),
            b'"' => {
                let (token, after) = rest.split_at(string_token_len(rest)?);
                self.string(token, indent, depth_left);
                Some(after)
            }
            _ => {
                let end = rest
                    .find(|c: char| matches!(c, ',' | ']' | '}') || JSON_SPACE.contains(&c))
                    .unwrap_or(rest.len());
                self.push(&rest[..end]);
                Some(&rest[end..])
            }
        }
    }

    fn container<'a>(
        &mut self,
        rest: &'a str,
        close: char,
        indent: usize,
        depth_left: usize,
    ) -> Option<&'a str> {
        let inner_depth = depth_left.checked_sub(1)?;
        let object = close == '}';
        self.push(if object { "{" } else { "[" });
        let mut rest = rest.trim_start_matches(JSON_SPACE);
        if let Some(after) = rest.strip_prefix(close) {
            self.push(if object { "}" } else { "]" });
            return Some(after);
        }
        loop {
            self.newline(indent + 1);
            if object {
                rest = rest.trim_start_matches(JSON_SPACE);
                let (key, after) = rest.split_at(string_token_len(rest)?);
                self.push(key);
                self.push(": ");
                rest = after.trim_start_matches(JSON_SPACE).strip_prefix(':')?;
            }
            rest = self
                .value(rest, indent + 1, inner_depth)?
                .trim_start_matches(JSON_SPACE);
            match rest.strip_prefix(',') {
                Some(after) => {
                    self.push(",");
                    rest = after;
                }
                None => break,
            }
        }
        self.newline(indent);
        self.push(if object { "}" } else { "]" });
        rest.strip_prefix(close)
    }

    /// A document in the string counts toward the same depth, and one that
    /// would nest too deep stays a string.
    fn string(&mut self, token: &str, indent: usize, depth_left: usize) {
        if let Ok(inner) = serde_json::from_str::<String>(token)
            && inner.trim_start().starts_with(['{', '['])
            && serde_json::from_str::<IgnoredAny>(&inner).is_ok()
        {
            let saved = (self.out.len(), self.total_len, self.cut);
            if self.value(&inner, indent, depth_left).is_some() {
                return;
            }
            (self.total_len, self.cut) = (saved.1, saved.2);
            self.out.truncate(saved.0);
        }
        self.push(token);
    }

    fn newline(&mut self, indent: usize) {
        self.push("\n");
        for _ in 0..indent {
            self.push("  ");
        }
    }

    fn push(&mut self, piece: &str) {
        self.total_len += piece.len();
        if self.cut {
            return;
        }
        let room = self.limit - self.out.len();
        if piece.len() <= room {
            self.out.push_str(piece);
        } else {
            self.out.push_str(&piece[..piece.floor_char_boundary(room)]);
            self.cut = true;
        }
    }
}

/// The length of the string token at the start of `text`, quotes included.
fn string_token_len(text: &str) -> Option<usize> {
    let mut escaped = false;
    for (index, byte) in text.bytes().enumerate().skip(1) {
        match byte {
            _ if escaped => escaped = false,
            b'\\' => escaped = true,
            b'"' => return Some(index + 1),
            _ => {}
        }
    }
    None
}

fn decode_header(kind: &str, bytes: &[u8]) -> Option<String> {
    let text = match kind {
        "string" => String::from_utf8(bytes.to_vec()).ok()?,
        // The SDK refuses any other byte, so it stays visible as base64.
        "bool" => match bytes {
            [0] => "false".to_owned(),
            [1] => "true".to_owned(),
            _ => return None,
        },
        "int8" => i8::from_le_bytes(bytes.try_into().ok()?).to_string(),
        "int16" => i16::from_le_bytes(bytes.try_into().ok()?).to_string(),
        "int32" => i32::from_le_bytes(bytes.try_into().ok()?).to_string(),
        "int64" => i64::from_le_bytes(bytes.try_into().ok()?).to_string(),
        "int128" => i128::from_le_bytes(bytes.try_into().ok()?).to_string(),
        "uint8" => u8::from_le_bytes(bytes.try_into().ok()?).to_string(),
        "uint16" => u16::from_le_bytes(bytes.try_into().ok()?).to_string(),
        "uint32" => u32::from_le_bytes(bytes.try_into().ok()?).to_string(),
        "uint64" => u64::from_le_bytes(bytes.try_into().ok()?).to_string(),
        "uint128" => u128::from_le_bytes(bytes.try_into().ok()?).to_string(),
        "float32" => f32::from_le_bytes(bytes.try_into().ok()?).to_string(),
        "float64" => f64::from_le_bytes(bytes.try_into().ok()?).to_string(),
        _ => return None,
    };
    Some(text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::HeaderEntry;

    fn field(kind: &str, bytes: &[u8]) -> HeaderField {
        HeaderField {
            kind: kind.to_owned(),
            value: STANDARD.encode(bytes),
        }
    }

    fn text(decoder: Decoder, payload: &[u8]) -> String {
        decoder.decode(payload, None).unwrap().text
    }

    #[test]
    fn given_json_with_nested_document_should_unnest_it_and_keep_numeric_strings() {
        let payload = br#"{"order":"{\"id\":7,\"tags\":\"[1,2]\"}","sku":"123"}"#;
        let decoded = text(Decoder::Json, payload);
        let value: serde_json::Value = serde_json::from_str(&decoded).unwrap();
        assert_eq!(value["order"]["id"], 7);
        assert_eq!(value["order"]["tags"][1], 2);
        assert_eq!(value["sku"], "123");
        assert!(decoded.contains('\n'), "should be pretty printed");
    }

    #[test]
    fn given_json_should_indent_as_serde_json_does() {
        let payload = r#" { "a" : [ 1, -2, 1.5, { "b": null, "c": true } ],
            "d": {}, "e": [ ], "f": "x\"y", "g": [[]] } "#;
        let value: serde_json::Value = serde_json::from_str(payload).unwrap();
        assert_eq!(
            text(Decoder::Json, payload.as_bytes()),
            serde_json::to_string_pretty(&value).unwrap()
        );
    }

    #[test]
    fn given_json_numbers_past_f64_precision_should_keep_their_digits() {
        let big = "18446744073709551617";
        let precise = "0.1000000000000000055511151231257827";
        let payload = format!(r#"{{"big":{big},"precise":{precise},"nested":"[{big}]"}}"#);
        let decoded = text(Decoder::Json, payload.as_bytes());
        assert!(decoded.contains(&format!(r#""big": {big},"#)), "{decoded}");
        assert!(
            decoded.contains(&format!(r#""precise": {precise},"#)),
            "{decoded}"
        );
        assert!(decoded.contains(&format!("\n    {big}\n")), "{decoded}");
    }

    #[test]
    fn given_json_object_should_keep_its_key_order() {
        let decoded = text(Decoder::Json, br#"{"zebra":1,"apple":2,"mango":3}"#);
        let positions: Vec<_> = ["zebra", "apple", "mango"]
            .iter()
            .map(|key| decoded.find(key).unwrap())
            .collect();
        assert!(positions.is_sorted(), "{decoded}");
    }

    #[test]
    fn given_nesting_past_the_budget_should_leave_strings_as_text() {
        let payload = r#"["[1]"]"#;
        let pretty = |depth| pretty_json(payload, depth, usize::MAX).unwrap().text;
        assert_eq!(pretty(1), "[\n  \"[1]\"\n]");
        assert_eq!(pretty(2), "[\n  [\n    1\n  ]\n]");
    }

    #[test]
    fn given_json_nested_past_the_limit_should_refuse_it_without_recursing() {
        let deep = format!("{}{}", "[".repeat(100_000), "]".repeat(100_000));
        assert_eq!(
            Decoder::Json.decode(deep.as_bytes(), None),
            Err(DecodeError::TooDeep)
        );
        let at_limit = format!(
            "{}{}",
            "[".repeat(MAX_JSON_DEPTH),
            "]".repeat(MAX_JSON_DEPTH)
        );
        assert!(Decoder::Json.decode(at_limit.as_bytes(), None).is_ok());
    }

    #[test]
    fn given_limit_should_keep_only_the_shown_json() {
        let payload = br#"{"name":"caf\u00e9","list":[1,2,3],"doc":"{\"a\":[1]}"}"#;
        let full = text(Decoder::Json, payload);
        for limit in [0, 1, 7, 20, full.len() - 1] {
            let shown = Decoder::Json.decode(payload, Some(limit)).unwrap();
            assert_eq!(shown.total_len, full.len(), "{limit}");
            assert_eq!(
                shown.text,
                full[..full.floor_char_boundary(limit)],
                "{limit}"
            );
        }
        assert!(
            !Decoder::Json
                .decode(payload, Some(full.len()))
                .unwrap()
                .is_cut()
        );
    }

    #[test]
    fn given_json_with_byte_order_mark_should_parse_and_keep_the_mark_in_text() {
        let payload = b"\xEF\xBB\xBF{\"a\":1}";
        assert_eq!(text(Decoder::Json, payload), "{\n  \"a\": 1\n}");
        assert_eq!(
            text(Decoder::String, payload).as_bytes(),
            payload,
            "the string view should keep the original bytes"
        );
    }

    #[test]
    fn given_invalid_payload_should_name_the_decoder_and_reason() {
        let error = Decoder::Json.decode(b"{not json", None).unwrap_err();
        assert!(
            error
                .to_string()
                .starts_with("the payload is not valid JSON: "),
            "{error}"
        );
        let xml_error = Decoder::Xml.decode(b"<a><b></a>", None).unwrap_err();
        assert!(
            xml_error
                .to_string()
                .starts_with("the payload is not valid XML: "),
            "{xml_error}"
        );
    }

    #[test]
    fn given_well_formed_xml_should_return_it_unchanged() {
        let xml = r#"<?xml version="1.0"?><order id="7"><sku>A</sku></order>"#;
        assert_eq!(text(Decoder::Xml, xml.as_bytes()), xml);
    }

    #[test]
    fn given_binary_payload_should_show_hex_or_refuse_to_parse() {
        let binary = [b'o', b'k', 0xff];
        assert_eq!(text(Decoder::String, &binary), "6f 6b ff");
        assert_eq!(
            Decoder::Json.decode(&binary, None),
            Err(DecodeError::NotUtf8(Decoder::Json))
        );
    }

    #[test]
    fn given_limit_should_format_only_the_shown_part() {
        let hex = Decoder::String.decode(&[0xff; 10], Some(8)).unwrap();
        assert_eq!(hex.text, "ff ff ff");
        assert_eq!(hex.total_len, 29);
        assert!(hex.is_cut());
        let text = Decoder::String.decode("aé".as_bytes(), Some(2)).unwrap();
        assert_eq!((text.text.as_str(), text.total_len), ("a", 3));
        let whole = Decoder::String.decode(b"abc", Some(3)).unwrap();
        assert!(!whole.is_cut());
    }

    #[test]
    fn given_decoder_name_in_any_case_should_parse() {
        assert_eq!(" JSON ".parse::<Decoder>(), Ok(Decoder::Json));
        assert!("protobuf".parse::<Decoder>().is_err());
    }

    #[test]
    fn given_header_kinds_should_decode_little_endian_values() {
        let cases = [
            (field("string", b"hello"), "hello"),
            (field("bool", &[1]), "true"),
            (field("bool", &[0]), "false"),
            (field("int16", &(-2_i16).to_le_bytes()), "-2"),
            (
                field("uint64", &u64::MAX.to_le_bytes()),
                "18446744073709551615",
            ),
            (
                field("int128", &i128::MIN.to_le_bytes()),
                &i128::MIN.to_string(),
            ),
            (field("float64", &1.5_f64.to_le_bytes()), "1.5"),
        ];
        for (header, expected) in cases {
            assert_eq!(header.to_string(), expected, "{}", header.kind);
        }
    }

    #[test]
    fn given_raw_or_mismatched_header_should_keep_base64() {
        let raw = field("raw", &[1, 2, 3]);
        assert_eq!(raw.to_string(), raw.value);
        let short = field("uint32", &[1, 2]);
        assert_eq!(short.to_string(), short.value);
        let malformed_bool = field("bool", &[2]);
        assert_eq!(malformed_bool.to_string(), malformed_bool.value);
        let long_bool = field("bool", &[1, 0]);
        assert_eq!(long_bool.to_string(), long_bool.value);
    }

    #[test]
    fn given_codec_header_should_find_its_value() {
        let trace = HeaderEntry {
            key: field("string", b"trace"),
            value: field("uint8", &[1]),
        };
        let codec = HeaderEntry {
            key: field("string", b"codec"),
            value: field("string", b"json"),
        };
        let headers = UserHeaders::Entries(vec![trace.clone(), codec]);
        assert_eq!(headers.codec().as_deref(), Some("json"));
        assert_eq!(UserHeaders::Entries(vec![trace]).codec(), None);
        assert_eq!(UserHeaders::Raw("AAEC".to_owned()).codec(), None);
    }

    #[test]
    fn given_raw_and_string_codec_keys_should_use_the_string_key() {
        // In the server's order: the raw kind sorts before the string kind.
        let raw = HeaderEntry {
            key: field("raw", b"codec"),
            value: field("string", b"xml"),
        };
        let string = HeaderEntry {
            key: field("string", b"codec"),
            value: field("string", b"json"),
        };
        let headers = UserHeaders::Entries(vec![raw.clone(), string]);
        assert_eq!(headers.codec().as_deref(), Some("json"));
        assert_eq!(UserHeaders::Entries(vec![raw]).codec(), None);
    }
}
