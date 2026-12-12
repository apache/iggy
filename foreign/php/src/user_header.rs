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

use std::collections::BTreeMap;
use std::str::FromStr;

use ext_php_rs::{exception::PhpResult, php_class, php_impl, types::Zval};
use iggy::prelude::{
    HeaderField, HeaderFieldMarker, HeaderKey, HeaderKind, HeaderValue, IggyError,
    IggyMessage as RustMessage,
};

use crate::client::integer_or_decimal;
use crate::error::to_php_exception;
use crate::options::scalar;

/// One user header of a message: a key and a value, each with its kind.
///
/// Keys of different kinds can hold the same bytes, so the headers of a message are a list. If
/// every key is a string, `array_column($message->userHeaders(), 'value', 'key')` gives the
/// values by key.
#[php_class]
#[php(name = "Iggy\\UserHeader")]
#[derive(Clone)]
pub struct UserHeader {
    key: HeaderKey,
    value: HeaderValue,
}

#[php_impl]
impl UserHeader {
    /// A null kind is the one of the PHP type: `string`, `int64`, `float64` or `bool`.
    ///
    /// `string` takes a UTF-8 string and `raw` any string, both of 1 to 255 bytes. `bool` takes a
    /// bool. `int8`, `int16`, `int32`, `int64`, `uint8`, `uint16` and `uint32` take an int in their
    /// range. `uint64`, `int128` and `uint128` also take a decimal string, because a PHP int ends
    /// at `PHP_INT_MAX`. `float32` and `float64` take a float or an int. A key or a value that does
    /// not fit its kind throws here. A string of a wrong length throws `InvalidHeaderKey` (4018)
    /// or `InvalidHeaderValue` (4019).
    #[php(constructor)]
    pub fn __construct(
        key: &Zval,
        value: &Zval,
        key_kind: Option<String>,
        value_kind: Option<String>,
    ) -> PhpResult<Self> {
        Ok(Self {
            key: header_field(key, key_kind, "key")?,
            value: header_field(value, value_kind, "value")?,
        })
    }

    /// The key in the PHP type of its kind, as `value` gives the value.
    #[php(getter)]
    pub fn key(&self) -> PhpResult<Zval> {
        scalar(&self.key)
    }

    #[php(getter, change_case = "snake_case")]
    pub fn key_kind(&self) -> String {
        self.key.kind().to_string()
    }

    /// The value in the PHP type of its kind. An integer above `PHP_INT_MAX` and every 128-bit
    /// integer is a decimal string.
    #[php(getter)]
    pub fn value(&self) -> PhpResult<Zval> {
        scalar(&self.value)
    }

    #[php(getter, change_case = "snake_case")]
    pub fn value_kind(&self) -> String {
        self.value.kind().to_string()
    }
}

/// The user headers of a message to send. A key that comes twice is refused, because the message
/// would keep only one of its values.
pub fn header_map(headers: &[&UserHeader]) -> PhpResult<BTreeMap<HeaderKey, HeaderValue>> {
    let mut map = BTreeMap::new();
    for header in headers {
        let replaced = map.insert(header.key.clone(), header.value.clone());
        if replaced.is_some() {
            return Err(to_php_exception(format!(
                "the user header key '{}' of kind {} comes twice",
                header.key.to_string_value(),
                header.key.kind()
            )));
        }
    }
    Ok(map)
}

/// The user headers of a message, an empty list when it has none.
pub fn user_headers(message: &RustMessage) -> PhpResult<Vec<UserHeader>> {
    let headers = message.user_headers_map().map_err(to_php_exception)?;
    Ok(headers
        .unwrap_or_default()
        .into_iter()
        .map(|(key, value)| UserHeader { key, value })
        .collect())
}

/// A header key or a header value from the argument of that name.
fn header_field<T: HeaderFieldMarker>(
    value: &Zval,
    kind: Option<String>,
    argument: &str,
) -> PhpResult<HeaderField<T>> {
    let kind = kind
        .map_or_else(
            || Ok(kind_of_type(value)),
            |kind| HeaderKind::from_str(&kind),
        )
        .map_err(to_php_exception)?;
    encode(value, kind)
        .map_err(to_php_exception)?
        .ok_or_else(|| {
            let accepted = accepted(kind);
            to_php_exception(format!("'{argument}' of kind {kind} must be {accepted}"))
        })
}

/// The kind of the PHP type. A value of any other type gets `string`, which then refuses it.
fn kind_of_type(value: &Zval) -> HeaderKind {
    if value.is_long() {
        HeaderKind::Int64
    } else if value.is_double() {
        HeaderKind::Float64
    } else if value.is_bool() {
        HeaderKind::Bool
    } else {
        HeaderKind::String
    }
}

/// The field of a PHP value, or none when the value does not fit the kind.
fn encode<T: HeaderFieldMarker>(
    value: &Zval,
    kind: HeaderKind,
) -> Result<Option<HeaderField<T>>, IggyError> {
    Ok(match kind {
        HeaderKind::Raw => value
            .zend_str()
            .map(|bytes| HeaderField::try_from(bytes.as_bytes()))
            .transpose()?,
        HeaderKind::String => value.str().map(HeaderField::try_from).transpose()?,
        HeaderKind::Bool => value.bool().map(Into::into),
        HeaderKind::Int8 => integer::<i8>(value).map(Into::into),
        HeaderKind::Int16 => integer::<i16>(value).map(Into::into),
        HeaderKind::Int32 => integer::<i32>(value).map(Into::into),
        HeaderKind::Int64 => integer::<i64>(value).map(Into::into),
        HeaderKind::Int128 => integer_or_decimal::<i128>(value).map(Into::into),
        HeaderKind::Uint8 => integer::<u8>(value).map(Into::into),
        HeaderKind::Uint16 => integer::<u16>(value).map(Into::into),
        HeaderKind::Uint32 => integer::<u32>(value).map(Into::into),
        HeaderKind::Uint64 => integer_or_decimal::<u64>(value).map(Into::into),
        HeaderKind::Uint128 => integer_or_decimal::<u128>(value).map(Into::into),
        HeaderKind::Float32 => float32(value).map(Into::into),
        HeaderKind::Float64 => float64(value).map(Into::into),
    })
}

const fn accepted(kind: HeaderKind) -> &'static str {
    match kind {
        HeaderKind::Raw => "a string",
        HeaderKind::String => "a UTF-8 string",
        HeaderKind::Bool => "a bool",
        HeaderKind::Int8
        | HeaderKind::Int16
        | HeaderKind::Int32
        | HeaderKind::Int64
        | HeaderKind::Uint8
        | HeaderKind::Uint16
        | HeaderKind::Uint32 => "an int in the range of the kind",
        HeaderKind::Int128 | HeaderKind::Uint64 | HeaderKind::Uint128 => {
            "an int or a decimal string in the range of the kind"
        }
        HeaderKind::Float32 => "a float or an int in the range of the kind",
        HeaderKind::Float64 => "a float or an int",
    }
}

fn integer<T: TryFrom<i64>>(value: &Zval) -> Option<T> {
    value.long().and_then(|number| T::try_from(number).ok())
}

#[expect(
    clippy::cast_precision_loss,
    reason = "round directly to the precision of the requested wire type"
)]
fn float64(value: &Zval) -> Option<f64> {
    value
        .double()
        .or_else(|| value.long().map(|number| number as f64))
}

/// The nearest 32-bit float. A float that only becomes infinite by the rounding has none.
///
/// An int converts in one rounding, because a rounding to `f64` first can move it onto the
/// midpoint of two 32-bit floats and the second rounding then picks the other one.
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    reason = "round directly to the precision of the requested wire type"
)]
fn float32(value: &Zval) -> Option<f32> {
    if let Some(number) = value.long() {
        return Some(number as f32);
    }
    let number = value.double()?;
    let rounded = number as f32;
    (rounded.is_finite() || !number.is_finite()).then_some(rounded)
}

// A string needs the PHP allocator, so the PHP tests cover the string kinds and decimal strings.
#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use ext_php_rs::convert::IntoZval;

    #[test]
    fn given_each_number_kind_when_building_a_field_should_keep_its_wire_value() {
        let cases: [(HeaderKind, Zval, HeaderValue); 13] = [
            (HeaderKind::Bool, zval(true), true.into()),
            (HeaderKind::Int8, zval(-8_i64), (-8_i8).into()),
            (HeaderKind::Int16, zval(-16_i64), (-16_i16).into()),
            (HeaderKind::Int32, zval(-32_i64), (-32_i32).into()),
            (HeaderKind::Int64, zval(i64::MIN), i64::MIN.into()),
            (HeaderKind::Int128, zval(-128_i64), (-128_i128).into()),
            (HeaderKind::Uint8, zval(8_i64), 8_u8.into()),
            (HeaderKind::Uint16, zval(16_i64), 16_u16.into()),
            (HeaderKind::Uint32, zval(32_i64), 32_u32.into()),
            (HeaderKind::Uint64, zval(64_i64), 64_u64.into()),
            (HeaderKind::Uint128, zval(128_i64), 128_u128.into()),
            (HeaderKind::Float32, zval(0.1_f64), 0.1_f32.into()),
            (HeaderKind::Float64, zval(3_i64), 3.0_f64.into()),
        ];
        for (kind, argument, expected) in cases {
            assert_eq!(encode(&argument, kind), Ok(Some(expected)));
        }
    }

    #[test]
    fn given_a_value_that_does_not_fit_its_kind_when_building_a_field_should_refuse_it() {
        for (kind, argument) in [
            (HeaderKind::Int8, zval(128_i64)),
            (HeaderKind::Uint8, zval(-1_i64)),
            (HeaderKind::Uint32, zval(1_i64 << 32)),
            (HeaderKind::Uint64, zval(-1_i64)),
            (HeaderKind::Uint128, zval(-1_i64)),
            (HeaderKind::Int64, zval(1.0_f64)),
            (HeaderKind::Float32, zval(1e39_f64)),
            (HeaderKind::Float64, zval(true)),
            (HeaderKind::Bool, zval(1_i64)),
            (HeaderKind::String, zval(1_i64)),
        ] {
            let field: Result<Option<HeaderValue>, _> = encode(&argument, kind);

            assert_eq!(field, Ok(None), "{kind}");
        }
    }

    #[test]
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_precision_loss,
        reason = "the fixture distinguishes single rounding from double rounding"
    )]
    fn given_an_int_just_above_a_midpoint_when_building_a_float32_should_round_it_once() {
        // 2^60 + 2^36 + 1 lies just above the midpoint of 2^60 and 2^60 + 2^37. As an f64 it is
        // the midpoint itself, which rounds to the even 2^60.
        let number: i64 = (1 << 60) + (1 << 36) + 1;
        let nearest = ((1_u64 << 60) + (1_u64 << 37)) as f32;
        assert_ne!((number as f64) as f32, nearest);

        let field: Result<Option<HeaderValue>, _> = encode(&zval(number), HeaderKind::Float32);

        assert_eq!(field, Ok(Some(nearest.into())));
    }

    #[test]
    fn given_a_message_without_headers_when_reading_them_should_return_an_empty_list() {
        let message = RustMessage::builder()
            .payload(Bytes::from_static(b"payload"))
            .build()
            .unwrap();

        assert!(user_headers(&message).is_ok_and(|headers| headers.is_empty()));
    }

    fn zval(value: impl IntoZval) -> Zval {
        value.into_zval(false).unwrap()
    }
}
