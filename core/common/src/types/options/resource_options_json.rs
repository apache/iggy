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

//! JSON form for [`ResourceOptions`].
//!
//! [`HeaderKey`] serializes as a struct (`kind` + base64 `value`), and JSON
//! object keys must be strings, so the derived impl fails outright with
//! "key must be a string" the moment a map is non-empty. Every HTTP response
//! carrying options goes through here instead, rendering the key as its plain
//! text. Binary transports are unaffected: they never touch serde.

use super::{HeaderKey, HeaderKind, HeaderValue, OptionValue, ResourceOptions};
use crate::IggyError;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::BTreeMap;
use std::str::FromStr;

/// One entry's JSON form: the value as text, its kind, and its provenance.
///
/// The text is reversible for every kind, so an HTTP reader rebuilds the
/// exact value a binary reader gets: UTF-8 for strings, `true`/`false`,
/// base-10 integers, standard padded base64 for raw bytes, and `0x`
/// followed by the IEEE-754 bits in fixed-width lowercase hex for floats.
#[derive(Serialize, Deserialize)]
struct OptionValueJson {
    value: String,
    kind: HeaderKind,
    explicit: bool,
}

/// # Errors
///
/// Propagates the serializer's own errors, and a stored value whose bytes
/// do not match its kind.
pub fn serialize<S: Serializer>(
    options: &ResourceOptions,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let readable = options
        .iter()
        .map(|(key, option)| {
            Ok((
                String::from_utf8_lossy(key.as_bytes()).into_owned(),
                OptionValueJson {
                    value: encode_value(&option.value).map_err(serde::ser::Error::custom)?,
                    kind: option.value.kind(),
                    explicit: option.explicit,
                },
            ))
        })
        .collect::<Result<BTreeMap<String, OptionValueJson>, S::Error>>()?;
    readable.serialize(serializer)
}

/// # Errors
///
/// Returns a deserializer error when a key is not a valid option name or a
/// value's text does not decode as its kind.
pub fn deserialize<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<ResourceOptions, D::Error> {
    let readable = BTreeMap::<String, OptionValueJson>::deserialize(deserializer)?;
    readable
        .into_iter()
        .map(|(key, option)| {
            let key = HeaderKey::from_str(&key).map_err(D::Error::custom)?;
            let value = decode_value(option.kind, &option.value).map_err(D::Error::custom)?;
            Ok((
                key,
                OptionValue {
                    value,
                    explicit: option.explicit,
                },
            ))
        })
        .collect()
}

/// The reversible text of `value` for its kind.
///
/// # Errors
///
/// `InvalidHeaderValue` when the bytes do not match the kind's size or
/// encoding.
pub fn encode_value(value: &HeaderValue) -> Result<String, IggyError> {
    let bytes = value.as_bytes();
    Ok(match value.kind() {
        HeaderKind::Raw => STANDARD.encode(bytes),
        HeaderKind::String => value.as_str()?.to_owned(),
        HeaderKind::Bool => value.as_bool()?.to_string(),
        HeaderKind::Int8 => value.as_int8()?.to_string(),
        HeaderKind::Int16 => value.as_int16()?.to_string(),
        HeaderKind::Int32 => value.as_int32()?.to_string(),
        HeaderKind::Int64 => value.as_int64()?.to_string(),
        HeaderKind::Int128 => value.as_int128()?.to_string(),
        HeaderKind::Uint8 => value.as_uint8()?.to_string(),
        HeaderKind::Uint16 => value.as_uint16()?.to_string(),
        HeaderKind::Uint32 => value.as_uint32()?.to_string(),
        HeaderKind::Uint64 => value.as_uint64()?.to_string(),
        HeaderKind::Uint128 => value.as_uint128()?.to_string(),
        HeaderKind::Float32 => format!("0x{:08x}", value.as_float32()?.to_bits()),
        HeaderKind::Float64 => format!("0x{:016x}", value.as_float64()?.to_bits()),
    })
}

/// The value `text` encodes for `kind`, the inverse of [`encode_value`].
///
/// # Errors
///
/// `InvalidHeaderValue` when the text is not the canonical form of a value
/// of that kind.
pub fn decode_value(kind: HeaderKind, text: &str) -> Result<HeaderValue, IggyError> {
    let value = match kind {
        HeaderKind::Raw => HeaderValue::from_raw(kind, &STANDARD.decode(text).map_err(invalid)?)?,
        HeaderKind::String => HeaderValue::try_from(text)?,
        HeaderKind::Bool => match text {
            "true" => HeaderValue::from(true),
            "false" => HeaderValue::from(false),
            _ => return Err(IggyError::InvalidHeaderValue),
        },
        HeaderKind::Int8 => HeaderValue::from(text.parse::<i8>().map_err(invalid)?),
        HeaderKind::Int16 => HeaderValue::from(text.parse::<i16>().map_err(invalid)?),
        HeaderKind::Int32 => HeaderValue::from(text.parse::<i32>().map_err(invalid)?),
        HeaderKind::Int64 => HeaderValue::from(text.parse::<i64>().map_err(invalid)?),
        HeaderKind::Int128 => HeaderValue::from(text.parse::<i128>().map_err(invalid)?),
        HeaderKind::Uint8 => HeaderValue::from(text.parse::<u8>().map_err(invalid)?),
        HeaderKind::Uint16 => HeaderValue::from(text.parse::<u16>().map_err(invalid)?),
        HeaderKind::Uint32 => HeaderValue::from(text.parse::<u32>().map_err(invalid)?),
        HeaderKind::Uint64 => HeaderValue::from(text.parse::<u64>().map_err(invalid)?),
        HeaderKind::Uint128 => HeaderValue::from(text.parse::<u128>().map_err(invalid)?),
        HeaderKind::Float32 => HeaderValue::from(f32::from_bits(
            u32::try_from(float_bits(text, 8)?).map_err(invalid)?,
        )),
        HeaderKind::Float64 => HeaderValue::from(f64::from_bits(float_bits(text, 16)?)),
    };
    // Reject non-canonical text (a leading `+`, padding variants, leading
    // zeros) so one value has one JSON form.
    if encode_value(&value)? != text {
        return Err(IggyError::InvalidHeaderValue);
    }
    Ok(value)
}

fn invalid<E>(_: E) -> IggyError {
    IggyError::InvalidHeaderValue
}

fn float_bits(text: &str, digits: usize) -> Result<u64, IggyError> {
    let hex = text
        .strip_prefix("0x")
        .filter(|hex| hex.len() == digits)
        .ok_or(IggyError::InvalidHeaderValue)?;
    u64::from_str_radix(hex, 16).map_err(|_| IggyError::InvalidHeaderValue)
}
