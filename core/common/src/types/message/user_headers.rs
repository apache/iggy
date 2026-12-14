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

use crate::error::IggyError;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_with::base64::Base64;
use serde_with::serde_as;
use std::collections::BTreeMap;
use std::fmt::{Display, Formatter};
use std::hash::{Hash, Hasher};
use std::marker::PhantomData;
use std::str::FromStr;

/// Type alias for header keys in user-defined message headers.
///
/// Header keys can be created from various types using `From`/`TryFrom` traits:
/// - Fixed-size types (infallible): `bool`, `i8`-`i128`, `u8`-`u128`, `f32`, `f64`
/// - Variable-size types (fallible, max 255 bytes): `&str`, `String`, `&[u8]`, `Vec<u8>`
///
/// Values can be extracted back using `TryFrom` or `as_*` methods.
///
/// # Examples
///
/// ```
/// use iggy_common::{HeaderKey, HeaderValue, IggyError};
///
/// // Create from string (most common)
/// let key = HeaderKey::try_from("content-type")?;
///
/// // Create from integer (for numeric keys)
/// let key: HeaderKey = 42u32.into();
///
/// // Extract value back
/// let num: u32 = key.try_into()?;
/// assert_eq!(num, 42);
/// # Ok::<(), IggyError>(())
/// ```
pub type HeaderKey = HeaderField<KeyMarker>;

/// Type alias for header values in user-defined message headers.
///
/// Header values can be created from various types using `From`/`TryFrom` traits:
/// - Fixed-size types (infallible): `bool`, `i8`-`i128`, `u8`-`u128`, `f32`, `f64`
/// - Variable-size types (fallible, max 255 bytes): `&str`, `String`, `&[u8]`, `Vec<u8>`
///
/// Values can be extracted back using `TryFrom` or `as_*` methods.
///
/// # Examples
///
/// ```
/// use iggy_common::{HeaderKey, HeaderValue, IggyError};
///
/// // Create from various types
/// let str_val = HeaderValue::try_from("text/plain")?;
/// let int_val: HeaderValue = 42i32.into();
/// let bool_val: HeaderValue = true.into();
/// let float_val: HeaderValue = 3.14f64.into();
///
/// // Extract values back using TryFrom
/// let num: i32 = int_val.try_into()?;
/// assert_eq!(num, 42);
///
/// // Or use as_* methods
/// let str_val = HeaderValue::try_from("hello")?;
/// assert_eq!(str_val.as_str()?, "hello");
/// # Ok::<(), IggyError>(())
/// ```
pub type HeaderValue = HeaderField<ValueMarker>;

/// Type alias for a collection of user-defined message headers.
pub type UserHeaders = BTreeMap<HeaderKey, HeaderValue>;

/// Marks a [`HeaderField`] as a header key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct KeyMarker;

/// Marks a [`HeaderField`] as a header value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ValueMarker;

mod private {
    pub trait Sealed {}
    impl Sealed for super::KeyMarker {}
    impl Sealed for super::ValueMarker {}
}

/// Sealed trait marking valid header field markers ([`KeyMarker`] and [`ValueMarker`]).
pub trait HeaderFieldMarker:
    std::fmt::Debug + Clone + Copy + PartialEq + Eq + Hash + private::Sealed
{
    /// The error for a field that is not valid: [`IggyError::InvalidHeaderKey`]
    /// for a key, [`IggyError::InvalidHeaderValue`] for a value.
    fn invalid_error() -> IggyError;
}

impl HeaderFieldMarker for KeyMarker {
    fn invalid_error() -> IggyError {
        IggyError::InvalidHeaderKey
    }
}

impl HeaderFieldMarker for ValueMarker {
    fn invalid_error() -> IggyError {
        IggyError::InvalidHeaderValue
    }
}

/// A typed header field that can be used as either a key or value in message headers.
///
/// `HeaderField` is a generic struct parameterized by a marker type (`KeyMarker` or `ValueMarker`)
/// to distinguish between keys and values at the type level. Use the type aliases
/// [`HeaderKey`] and [`HeaderValue`] instead of using this struct directly.
///
/// # Creating Header Fields
///
/// Use `From` trait for fixed-size types (infallible):
/// ```
/// use iggy_common::HeaderValue;
///
/// let val: HeaderValue = 42i32.into();
/// let val: HeaderValue = true.into();
/// let val: HeaderValue = 3.14f64.into();
/// ```
///
/// Use `TryFrom` trait for variable-size types (fallible, max 255 bytes):
/// ```
/// use iggy_common::{HeaderValue, IggyError};
///
/// let val = HeaderValue::try_from("hello")?;
/// let val = HeaderValue::try_from(vec![1u8, 2, 3])?;
/// # Ok::<(), IggyError>(())
/// ```
///
/// # Extracting Values
///
/// Use `TryFrom` to extract values (returns error if kind doesn't match):
/// ```
/// use iggy_common::{HeaderValue, IggyError};
///
/// let val: HeaderValue = 42i32.into();
/// let num: i32 = val.try_into()?;
///
/// // Using reference to avoid consuming the value
/// let val: HeaderValue = 100u64.into();
/// let num: u64 = (&val).try_into()?;
/// // val is still usable here
/// # Ok::<(), IggyError>(())
/// ```
///
/// Or use `as_*` methods:
/// ```
/// use iggy_common::{HeaderValue, IggyError};
///
/// let val: HeaderValue = 42i32.into();
/// assert_eq!(val.as_int32()?, 42);
/// # Ok::<(), IggyError>(())
/// ```
#[serde_as]
#[derive(Debug, Serialize, Clone, PartialEq, Eq)]
pub struct HeaderField<T> {
    kind: HeaderKind,
    #[serde_as(as = "Base64")]
    value: Bytes,
    #[serde(skip)]
    _marker: PhantomData<T>,
}

#[serde_as]
#[derive(Deserialize)]
struct RawHeaderField {
    kind: HeaderKind,
    #[serde_as(as = "Base64")]
    value: Bytes,
}

impl<'de, T: HeaderFieldMarker> Deserialize<'de> for HeaderField<T> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = RawHeaderField::deserialize(deserializer)?;
        Self::from_raw_bytes(raw.kind, raw.value).map_err(serde::de::Error::custom)
    }
}

impl<T> HeaderField<T> {
    /// Returns the kind of this header field.
    pub const fn kind(&self) -> HeaderKind {
        self.kind
    }

    /// Returns a clone of the raw bytes value.
    pub fn value(&self) -> Bytes {
        self.value.clone()
    }

    /// Returns a reference to the raw bytes value.
    pub fn as_bytes(&self) -> &[u8] {
        &self.value
    }
}

/// Indicates the type of value stored in a [`HeaderField`].
///
/// This enum is used to track what type of data is stored in the header's raw bytes,
/// enabling proper deserialization and type checking when extracting values.
///
/// # Supported Types
///
/// | Kind | Rust Type | Size (bytes) |
/// |------|-----------|--------------|
/// | `Raw` | `&[u8]` / `Vec<u8>` | 1-255 |
/// | `String` | `&str` / `String` | 1-255 |
/// | `Bool` | `bool` | 1 |
/// | `Int8` | `i8` | 1 |
/// | `Int16` | `i16` | 2 |
/// | `Int32` | `i32` | 4 |
/// | `Int64` | `i64` | 8 |
/// | `Int128` | `i128` | 16 |
/// | `Uint8` | `u8` | 1 |
/// | `Uint16` | `u16` | 2 |
/// | `Uint32` | `u32` | 4 |
/// | `Uint64` | `u64` | 8 |
/// | `Uint128` | `u128` | 16 |
/// | `Float32` | `f32` | 4 |
/// | `Float64` | `f64` | 8 |
#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum HeaderKind {
    /// Raw binary data.
    Raw,
    /// UTF-8 encoded string.
    String,
    /// Boolean value.
    Bool,
    /// Signed 8-bit integer.
    Int8,
    /// Signed 16-bit integer.
    Int16,
    /// Signed 32-bit integer.
    Int32,
    /// Signed 64-bit integer.
    Int64,
    /// Signed 128-bit integer.
    Int128,
    /// Unsigned 8-bit integer.
    Uint8,
    /// Unsigned 16-bit integer.
    Uint16,
    /// Unsigned 32-bit integer.
    Uint32,
    /// Unsigned 64-bit integer.
    Uint64,
    /// Unsigned 128-bit integer.
    Uint128,
    /// 32-bit floating point number.
    Float32,
    /// 64-bit floating point number.
    Float64,
}

impl HeaderKind {
    /// The wire code of the kind, 1 to 15.
    #[must_use]
    pub const fn as_code(&self) -> u8 {
        match self {
            Self::Raw => 1,
            Self::String => 2,
            Self::Bool => 3,
            Self::Int8 => 4,
            Self::Int16 => 5,
            Self::Int32 => 6,
            Self::Int64 => 7,
            Self::Int128 => 8,
            Self::Uint8 => 9,
            Self::Uint16 => 10,
            Self::Uint32 => 11,
            Self::Uint64 => 12,
            Self::Uint128 => 13,
            Self::Float32 => 14,
            Self::Float64 => 15,
        }
    }

    /// The kind of a wire code.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidHeaderKind`] for a code outside 1 to 15.
    pub const fn from_code(code: u8) -> Result<Self, IggyError> {
        match code {
            1 => Ok(Self::Raw),
            2 => Ok(Self::String),
            3 => Ok(Self::Bool),
            4 => Ok(Self::Int8),
            5 => Ok(Self::Int16),
            6 => Ok(Self::Int32),
            7 => Ok(Self::Int64),
            8 => Ok(Self::Int128),
            9 => Ok(Self::Uint8),
            10 => Ok(Self::Uint16),
            11 => Ok(Self::Uint32),
            12 => Ok(Self::Uint64),
            13 => Ok(Self::Uint128),
            14 => Ok(Self::Float32),
            15 => Ok(Self::Float64),
            _ => Err(IggyError::InvalidHeaderKind(code)),
        }
    }

    pub(crate) const fn expected_size(self) -> Option<usize> {
        match self {
            Self::Raw | Self::String => None,
            Self::Bool | Self::Int8 | Self::Uint8 => Some(1),
            Self::Int16 | Self::Uint16 => Some(2),
            Self::Int32 | Self::Uint32 | Self::Float32 => Some(4),
            Self::Int64 | Self::Uint64 | Self::Float64 => Some(8),
            Self::Int128 | Self::Uint128 => Some(16),
        }
    }
}

impl Ord for HeaderKind {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.as_code().cmp(&other.as_code())
    }
}

impl PartialOrd for HeaderKind {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl FromStr for HeaderKind {
    type Err = IggyError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "raw" => Ok(Self::Raw),
            "string" => Ok(Self::String),
            "bool" => Ok(Self::Bool),
            "int8" => Ok(Self::Int8),
            "int16" => Ok(Self::Int16),
            "int32" => Ok(Self::Int32),
            "int64" => Ok(Self::Int64),
            "int128" => Ok(Self::Int128),
            "uint8" => Ok(Self::Uint8),
            "uint16" => Ok(Self::Uint16),
            "uint32" => Ok(Self::Uint32),
            "uint64" => Ok(Self::Uint64),
            "uint128" => Ok(Self::Uint128),
            "float32" => Ok(Self::Float32),
            "float64" => Ok(Self::Float64),
            _ => Err(IggyError::CannotParseHeaderKind(s.to_string())),
        }
    }
}

impl Display for HeaderKind {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        match *self {
            Self::Raw => write!(f, "raw"),
            Self::String => write!(f, "string"),
            Self::Bool => write!(f, "bool"),
            Self::Int8 => write!(f, "int8"),
            Self::Int16 => write!(f, "int16"),
            Self::Int32 => write!(f, "int32"),
            Self::Int64 => write!(f, "int64"),
            Self::Int128 => write!(f, "int128"),
            Self::Uint8 => write!(f, "uint8"),
            Self::Uint16 => write!(f, "uint16"),
            Self::Uint32 => write!(f, "uint32"),
            Self::Uint64 => write!(f, "uint64"),
            Self::Uint128 => write!(f, "uint128"),
            Self::Float32 => write!(f, "float32"),
            Self::Float64 => write!(f, "float64"),
        }
    }
}

impl<T> Display for HeaderField<T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: ", self.kind)?;
        write!(f, "{}", self.to_string_value())
    }
}

impl<T> Hash for HeaderField<T> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.kind.hash(state);
        self.value.hash(state);
    }
}

impl<T: HeaderFieldMarker> FromStr for HeaderField<T> {
    type Err = IggyError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::try_from(s)
    }
}

impl<T> HeaderField<T> {
    /// The bytes of a `Raw` field.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidHeaderValue`] when the kind is not `Raw`.
    pub fn as_raw(&self) -> Result<&[u8], IggyError> {
        if self.kind != HeaderKind::Raw {
            return Err(IggyError::InvalidHeaderValue);
        }
        Ok(&self.value)
    }

    /// The text of a `String` field.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidHeaderValue`] when the kind is not `String`, and
    /// [`IggyError::InvalidUtf8`] when the bytes are not UTF-8.
    pub fn as_str(&self) -> Result<&str, IggyError> {
        if self.kind != HeaderKind::String {
            return Err(IggyError::InvalidHeaderValue);
        }
        std::str::from_utf8(&self.value).map_err(|_| IggyError::InvalidUtf8)
    }

    /// The value of a `Bool` field.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidHeaderValue`] when the kind is not `Bool`, or the
    /// value is not one byte of 0 or 1.
    pub fn as_bool(&self) -> Result<bool, IggyError> {
        if self.kind != HeaderKind::Bool {
            return Err(IggyError::InvalidHeaderValue);
        }
        let bytes: [u8; 1] = self
            .value
            .as_ref()
            .try_into()
            .map_err(|_| IggyError::InvalidHeaderValue)?;
        match bytes[0] {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(IggyError::InvalidHeaderValue),
        }
    }

    /// The value of a `Int8` field.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidHeaderValue`] when the kind is not `Int8`, or the
    /// value is not 1 byte.
    pub fn as_int8(&self) -> Result<i8, IggyError> {
        if self.kind != HeaderKind::Int8 {
            return Err(IggyError::InvalidHeaderValue);
        }
        self.value
            .as_ref()
            .try_into()
            .map(i8::from_le_bytes)
            .map_err(|_| IggyError::InvalidHeaderValue)
    }

    /// The value of a `Int16` field.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidHeaderValue`] when the kind is not `Int16`, or the
    /// value is not 2 bytes.
    pub fn as_int16(&self) -> Result<i16, IggyError> {
        if self.kind != HeaderKind::Int16 {
            return Err(IggyError::InvalidHeaderValue);
        }
        self.value
            .as_ref()
            .try_into()
            .map(i16::from_le_bytes)
            .map_err(|_| IggyError::InvalidHeaderValue)
    }

    /// The value of a `Int32` field.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidHeaderValue`] when the kind is not `Int32`, or the
    /// value is not 4 bytes.
    pub fn as_int32(&self) -> Result<i32, IggyError> {
        if self.kind != HeaderKind::Int32 {
            return Err(IggyError::InvalidHeaderValue);
        }
        self.value
            .as_ref()
            .try_into()
            .map(i32::from_le_bytes)
            .map_err(|_| IggyError::InvalidHeaderValue)
    }

    /// The value of a `Int64` field.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidHeaderValue`] when the kind is not `Int64`, or the
    /// value is not 8 bytes.
    pub fn as_int64(&self) -> Result<i64, IggyError> {
        if self.kind != HeaderKind::Int64 {
            return Err(IggyError::InvalidHeaderValue);
        }
        self.value
            .as_ref()
            .try_into()
            .map(i64::from_le_bytes)
            .map_err(|_| IggyError::InvalidHeaderValue)
    }

    /// The value of a `Int128` field.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidHeaderValue`] when the kind is not `Int128`, or the
    /// value is not 16 bytes.
    pub fn as_int128(&self) -> Result<i128, IggyError> {
        if self.kind != HeaderKind::Int128 {
            return Err(IggyError::InvalidHeaderValue);
        }
        self.value
            .as_ref()
            .try_into()
            .map(i128::from_le_bytes)
            .map_err(|_| IggyError::InvalidHeaderValue)
    }

    /// The value of a `Uint8` field.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidHeaderValue`] when the kind is not `Uint8`, or the
    /// value is not 1 byte.
    pub fn as_uint8(&self) -> Result<u8, IggyError> {
        if self.kind != HeaderKind::Uint8 {
            return Err(IggyError::InvalidHeaderValue);
        }
        self.value
            .as_ref()
            .try_into()
            .map(u8::from_le_bytes)
            .map_err(|_| IggyError::InvalidHeaderValue)
    }

    /// The value of a `Uint16` field.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidHeaderValue`] when the kind is not `Uint16`, or the
    /// value is not 2 bytes.
    pub fn as_uint16(&self) -> Result<u16, IggyError> {
        if self.kind != HeaderKind::Uint16 {
            return Err(IggyError::InvalidHeaderValue);
        }
        self.value
            .as_ref()
            .try_into()
            .map(u16::from_le_bytes)
            .map_err(|_| IggyError::InvalidHeaderValue)
    }

    /// The value of a `Uint32` field.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidHeaderValue`] when the kind is not `Uint32`, or the
    /// value is not 4 bytes.
    pub fn as_uint32(&self) -> Result<u32, IggyError> {
        if self.kind != HeaderKind::Uint32 {
            return Err(IggyError::InvalidHeaderValue);
        }
        self.value
            .as_ref()
            .try_into()
            .map(u32::from_le_bytes)
            .map_err(|_| IggyError::InvalidHeaderValue)
    }

    /// The value of a `Uint64` field.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidHeaderValue`] when the kind is not `Uint64`, or the
    /// value is not 8 bytes.
    pub fn as_uint64(&self) -> Result<u64, IggyError> {
        if self.kind != HeaderKind::Uint64 {
            return Err(IggyError::InvalidHeaderValue);
        }
        self.value
            .as_ref()
            .try_into()
            .map(u64::from_le_bytes)
            .map_err(|_| IggyError::InvalidHeaderValue)
    }

    /// The value of a `Uint128` field.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidHeaderValue`] when the kind is not `Uint128`, or the
    /// value is not 16 bytes.
    pub fn as_uint128(&self) -> Result<u128, IggyError> {
        if self.kind != HeaderKind::Uint128 {
            return Err(IggyError::InvalidHeaderValue);
        }
        self.value
            .as_ref()
            .try_into()
            .map(u128::from_le_bytes)
            .map_err(|_| IggyError::InvalidHeaderValue)
    }

    /// The value of a `Float32` field.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidHeaderValue`] when the kind is not `Float32`, or the
    /// value is not 4 bytes.
    pub fn as_float32(&self) -> Result<f32, IggyError> {
        if self.kind != HeaderKind::Float32 {
            return Err(IggyError::InvalidHeaderValue);
        }
        self.value
            .as_ref()
            .try_into()
            .map(f32::from_le_bytes)
            .map_err(|_| IggyError::InvalidHeaderValue)
    }

    /// The value of a `Float64` field.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidHeaderValue`] when the kind is not `Float64`, or the
    /// value is not 8 bytes.
    pub fn as_float64(&self) -> Result<f64, IggyError> {
        if self.kind != HeaderKind::Float64 {
            return Err(IggyError::InvalidHeaderValue);
        }
        self.value
            .as_ref()
            .try_into()
            .map(f64::from_le_bytes)
            .map_err(|_| IggyError::InvalidHeaderValue)
    }

    /// The value as display text. `String` prints its text with invalid UTF-8
    /// replaced, `Raw` prints the `Debug` form of its bytes, and a number or a
    /// bool prints its value. A number of the wrong size, or an empty bool,
    /// prints as a `<malformed ...>` marker.
    pub fn to_string_value(&self) -> String {
        match self.kind {
            HeaderKind::Raw => format!("{:?}", self.value),
            HeaderKind::String => String::from_utf8_lossy(&self.value).to_string(),
            HeaderKind::Bool => {
                if self.value.is_empty() {
                    "<malformed bool>".to_string()
                } else {
                    format!("{}", self.value[0] != 0)
                }
            }
            HeaderKind::Int8 => self.value.as_ref().try_into().map_or_else(
                |_| "<malformed int8>".to_string(),
                |b| i8::from_le_bytes(b).to_string(),
            ),
            HeaderKind::Int16 => self.value.as_ref().try_into().map_or_else(
                |_| "<malformed int16>".to_string(),
                |b| i16::from_le_bytes(b).to_string(),
            ),
            HeaderKind::Int32 => self.value.as_ref().try_into().map_or_else(
                |_| "<malformed int32>".to_string(),
                |b| i32::from_le_bytes(b).to_string(),
            ),
            HeaderKind::Int64 => self.value.as_ref().try_into().map_or_else(
                |_| "<malformed int64>".to_string(),
                |b| i64::from_le_bytes(b).to_string(),
            ),
            HeaderKind::Int128 => self.value.as_ref().try_into().map_or_else(
                |_| "<malformed int128>".to_string(),
                |b| i128::from_le_bytes(b).to_string(),
            ),
            HeaderKind::Uint8 => self.value.as_ref().try_into().map_or_else(
                |_| "<malformed uint8>".to_string(),
                |b| u8::from_le_bytes(b).to_string(),
            ),
            HeaderKind::Uint16 => self.value.as_ref().try_into().map_or_else(
                |_| "<malformed uint16>".to_string(),
                |b| u16::from_le_bytes(b).to_string(),
            ),
            HeaderKind::Uint32 => self.value.as_ref().try_into().map_or_else(
                |_| "<malformed uint32>".to_string(),
                |b| u32::from_le_bytes(b).to_string(),
            ),
            HeaderKind::Uint64 => self.value.as_ref().try_into().map_or_else(
                |_| "<malformed uint64>".to_string(),
                |b| u64::from_le_bytes(b).to_string(),
            ),
            HeaderKind::Uint128 => self.value.as_ref().try_into().map_or_else(
                |_| "<malformed uint128>".to_string(),
                |b| u128::from_le_bytes(b).to_string(),
            ),
            HeaderKind::Float32 => self.value.as_ref().try_into().map_or_else(
                |_| "<malformed float32>".to_string(),
                |b| f32::from_le_bytes(b).to_string(),
            ),
            HeaderKind::Float64 => self.value.as_ref().try_into().map_or_else(
                |_| "<malformed float64>".to_string(),
                |b| f64::from_le_bytes(b).to_string(),
            ),
        }
    }

    pub(crate) fn new_unchecked(kind: HeaderKind, value: &[u8]) -> Self {
        Self {
            kind,
            value: Bytes::copy_from_slice(value),
            _marker: PhantomData,
        }
    }
}

impl<T: HeaderFieldMarker> HeaderField<T> {
    /// Wrap raw wire bytes as a field of `kind`.
    ///
    /// The option catalog hands out each key's default as a kind plus bytes, so
    /// anything rendering a catalog entry needs a way back to a typed field.
    ///
    /// # Errors
    ///
    /// `IggyError::InvalidHeaderKey` or `IggyError::InvalidHeaderValue` when a
    /// fixed-size kind's payload is the wrong length, or the payload exceeds
    /// the field length limit.
    pub fn from_raw(kind: HeaderKind, value: &[u8]) -> Result<Self, IggyError> {
        Self::validate_raw(kind, value.len())?;
        Ok(Self::new_unchecked(kind, value))
    }

    /// Wrap owned wire `Bytes` as a field of `kind`.
    ///
    /// Validates length constraints and moves `value` without copying.
    ///
    /// # Errors
    ///
    /// `IggyError::InvalidHeaderKey` or `IggyError::InvalidHeaderValue` when a
    /// fixed-size kind's payload is the wrong length, or the payload exceeds
    /// the field length limit.
    pub fn from_raw_bytes(kind: HeaderKind, value: Bytes) -> Result<Self, IggyError> {
        Self::validate_raw(kind, value.len())?;
        Ok(Self {
            kind,
            value,
            _marker: PhantomData,
        })
    }

    fn validate_raw(kind: HeaderKind, len: usize) -> Result<(), IggyError> {
        // 255 is the field length the TLV codec's own `TryFrom` impls enforce.
        if len == 0 || len > 255 {
            return Err(T::invalid_error());
        }
        if let Some(expected) = kind.expected_size()
            && len != expected
        {
            return Err(T::invalid_error());
        }
        Ok(())
    }
}

impl<T: Eq> Ord for HeaderField<T> {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.kind.as_code(), &self.value).cmp(&(other.kind.as_code(), &other.value))
    }
}

impl<T: Eq> PartialOrd for HeaderField<T> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl<T: HeaderFieldMarker> TryFrom<&str> for HeaderField<T> {
    type Error = IggyError;
    fn try_from(value: &str) -> Result<Self, Self::Error> {
        if value.is_empty() || value.len() > 255 {
            return Err(T::invalid_error());
        }
        Ok(Self::new_unchecked(HeaderKind::String, value.as_bytes()))
    }
}

impl<T: HeaderFieldMarker> TryFrom<String> for HeaderField<T> {
    type Error = IggyError;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::try_from(value.as_str())
    }
}

impl<T: HeaderFieldMarker> TryFrom<&[u8]> for HeaderField<T> {
    type Error = IggyError;
    fn try_from(value: &[u8]) -> Result<Self, Self::Error> {
        if value.is_empty() || value.len() > 255 {
            return Err(T::invalid_error());
        }
        Ok(Self::new_unchecked(HeaderKind::Raw, value))
    }
}

impl<T: HeaderFieldMarker> TryFrom<Vec<u8>> for HeaderField<T> {
    type Error = IggyError;
    fn try_from(value: Vec<u8>) -> Result<Self, Self::Error> {
        Self::try_from(value.as_slice())
    }
}

impl<T> From<bool> for HeaderField<T> {
    fn from(value: bool) -> Self {
        Self::new_unchecked(HeaderKind::Bool, if value { &[1] } else { &[0] })
    }
}

impl<T> From<i8> for HeaderField<T> {
    fn from(value: i8) -> Self {
        Self::new_unchecked(HeaderKind::Int8, &value.to_le_bytes())
    }
}

impl<T> From<i16> for HeaderField<T> {
    fn from(value: i16) -> Self {
        Self::new_unchecked(HeaderKind::Int16, &value.to_le_bytes())
    }
}

impl<T> From<i32> for HeaderField<T> {
    fn from(value: i32) -> Self {
        Self::new_unchecked(HeaderKind::Int32, &value.to_le_bytes())
    }
}

impl<T> From<i64> for HeaderField<T> {
    fn from(value: i64) -> Self {
        Self::new_unchecked(HeaderKind::Int64, &value.to_le_bytes())
    }
}

impl<T> From<i128> for HeaderField<T> {
    fn from(value: i128) -> Self {
        Self::new_unchecked(HeaderKind::Int128, &value.to_le_bytes())
    }
}

impl<T> From<u8> for HeaderField<T> {
    fn from(value: u8) -> Self {
        Self::new_unchecked(HeaderKind::Uint8, &value.to_le_bytes())
    }
}

impl<T> From<u16> for HeaderField<T> {
    fn from(value: u16) -> Self {
        Self::new_unchecked(HeaderKind::Uint16, &value.to_le_bytes())
    }
}

impl<T> From<u32> for HeaderField<T> {
    fn from(value: u32) -> Self {
        Self::new_unchecked(HeaderKind::Uint32, &value.to_le_bytes())
    }
}

impl<T> From<u64> for HeaderField<T> {
    fn from(value: u64) -> Self {
        Self::new_unchecked(HeaderKind::Uint64, &value.to_le_bytes())
    }
}

impl<T> From<u128> for HeaderField<T> {
    fn from(value: u128) -> Self {
        Self::new_unchecked(HeaderKind::Uint128, &value.to_le_bytes())
    }
}

impl<T> From<f32> for HeaderField<T> {
    fn from(value: f32) -> Self {
        Self::new_unchecked(HeaderKind::Float32, &value.to_le_bytes())
    }
}

impl<T> From<f64> for HeaderField<T> {
    fn from(value: f64) -> Self {
        Self::new_unchecked(HeaderKind::Float64, &value.to_le_bytes())
    }
}

impl<T> TryFrom<HeaderField<T>> for bool {
    type Error = IggyError;
    fn try_from(field: HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_bool()
    }
}

impl<T> TryFrom<&HeaderField<T>> for bool {
    type Error = IggyError;
    fn try_from(field: &HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_bool()
    }
}

impl<T> TryFrom<HeaderField<T>> for i8 {
    type Error = IggyError;
    fn try_from(field: HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_int8()
    }
}

impl<T> TryFrom<&HeaderField<T>> for i8 {
    type Error = IggyError;
    fn try_from(field: &HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_int8()
    }
}

impl<T> TryFrom<HeaderField<T>> for i16 {
    type Error = IggyError;
    fn try_from(field: HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_int16()
    }
}

impl<T> TryFrom<&HeaderField<T>> for i16 {
    type Error = IggyError;
    fn try_from(field: &HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_int16()
    }
}

impl<T> TryFrom<HeaderField<T>> for i32 {
    type Error = IggyError;
    fn try_from(field: HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_int32()
    }
}

impl<T> TryFrom<&HeaderField<T>> for i32 {
    type Error = IggyError;
    fn try_from(field: &HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_int32()
    }
}

impl<T> TryFrom<HeaderField<T>> for i64 {
    type Error = IggyError;
    fn try_from(field: HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_int64()
    }
}

impl<T> TryFrom<&HeaderField<T>> for i64 {
    type Error = IggyError;
    fn try_from(field: &HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_int64()
    }
}

impl<T> TryFrom<HeaderField<T>> for i128 {
    type Error = IggyError;
    fn try_from(field: HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_int128()
    }
}

impl<T> TryFrom<&HeaderField<T>> for i128 {
    type Error = IggyError;
    fn try_from(field: &HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_int128()
    }
}

impl<T> TryFrom<HeaderField<T>> for u8 {
    type Error = IggyError;
    fn try_from(field: HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_uint8()
    }
}

impl<T> TryFrom<&HeaderField<T>> for u8 {
    type Error = IggyError;
    fn try_from(field: &HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_uint8()
    }
}

impl<T> TryFrom<HeaderField<T>> for u16 {
    type Error = IggyError;
    fn try_from(field: HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_uint16()
    }
}

impl<T> TryFrom<&HeaderField<T>> for u16 {
    type Error = IggyError;
    fn try_from(field: &HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_uint16()
    }
}

impl<T> TryFrom<HeaderField<T>> for u32 {
    type Error = IggyError;
    fn try_from(field: HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_uint32()
    }
}

impl<T> TryFrom<&HeaderField<T>> for u32 {
    type Error = IggyError;
    fn try_from(field: &HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_uint32()
    }
}

impl<T> TryFrom<HeaderField<T>> for u64 {
    type Error = IggyError;
    fn try_from(field: HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_uint64()
    }
}

impl<T> TryFrom<&HeaderField<T>> for u64 {
    type Error = IggyError;
    fn try_from(field: &HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_uint64()
    }
}

impl<T> TryFrom<HeaderField<T>> for u128 {
    type Error = IggyError;
    fn try_from(field: HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_uint128()
    }
}

impl<T> TryFrom<&HeaderField<T>> for u128 {
    type Error = IggyError;
    fn try_from(field: &HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_uint128()
    }
}

impl<T> TryFrom<HeaderField<T>> for f32 {
    type Error = IggyError;
    fn try_from(field: HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_float32()
    }
}

impl<T> TryFrom<&HeaderField<T>> for f32 {
    type Error = IggyError;
    fn try_from(field: &HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_float32()
    }
}

impl<T> TryFrom<HeaderField<T>> for f64 {
    type Error = IggyError;
    fn try_from(field: HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_float64()
    }
}

impl<T> TryFrom<&HeaderField<T>> for f64 {
    type Error = IggyError;
    fn try_from(field: &HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_float64()
    }
}

impl<T> TryFrom<HeaderField<T>> for String {
    type Error = IggyError;
    fn try_from(field: HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_str().map(std::borrow::ToOwned::to_owned)
    }
}

impl<T> TryFrom<&HeaderField<T>> for String {
    type Error = IggyError;
    fn try_from(field: &HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_str().map(std::borrow::ToOwned::to_owned)
    }
}

impl<T> TryFrom<HeaderField<T>> for Vec<u8> {
    type Error = IggyError;
    fn try_from(field: HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_raw().map(<[u8]>::to_vec)
    }
}

impl<T> TryFrom<&HeaderField<T>> for Vec<u8> {
    type Error = IggyError;
    fn try_from(field: &HeaderField<T>) -> Result<Self, Self::Error> {
        field.as_raw().map(<[u8]>::to_vec)
    }
}

/// One user header as a key and value pair, the form a header takes in JSON.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct HeaderEntry {
    /// Key of the header, unique within a message.
    pub key: HeaderKey,
    /// Typed value of the header.
    pub value: HeaderValue,
}

/// A [`HeaderEntry`] as JSON carries it, before either field is checked, so a
/// caller that needs the refusal as an [`IggyError`] rather than a serde error
/// can convert it with `HeaderEntry::try_from`.
#[derive(Deserialize)]
pub struct RawHeaderEntry {
    key: RawHeaderField,
    value: RawHeaderField,
}

impl TryFrom<RawHeaderEntry> for HeaderEntry {
    type Error = IggyError;

    fn try_from(entry: RawHeaderEntry) -> Result<Self, Self::Error> {
        Ok(Self {
            key: HeaderKey::from_raw_bytes(entry.key.kind, entry.key.value)?,
            value: HeaderValue::from_raw_bytes(entry.value.kind, entry.value.value)?,
        })
    }
}

/// Serializes optional user headers as a list of [`HeaderEntry`], or as none.
/// It is the `serialize_with` function of a user headers field.
///
/// # Errors
///
/// The error of `serializer`.
pub fn serialize_headers<S>(headers: &Option<UserHeaders>, serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    use serde::ser::SerializeSeq;

    match headers {
        Some(map) => {
            let mut seq = serializer.serialize_seq(Some(map.len()))?;
            for (key, value) in map {
                seq.serialize_element(&HeaderEntry {
                    key: key.clone(),
                    value: value.clone(),
                })?;
            }
            seq.end()
        }
        None => serializer.serialize_none(),
    }
}

/// Deserializes optional user headers from a list of [`HeaderEntry`], or
/// from none. A later entry replaces an earlier one with the same key. It is
/// the `deserialize_with` function of a user headers field.
///
/// # Errors
///
/// The error of `deserializer` for input that is neither null nor a list of
/// valid entries.
pub fn deserialize_headers<'de, D>(deserializer: D) -> Result<Option<UserHeaders>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let entries: Option<Vec<HeaderEntry>> = Option::deserialize(deserializer)?;
    Ok(entries.map(|entries| {
        let mut headers = UserHeaders::new();
        for entry in entries {
            let _: Option<HeaderValue> = headers.insert(entry.key, entry.value);
        }
        headers
    }))
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for each step"
)]
mod tests {
    use super::*;
    use crate::wire_conversions::{user_headers_from_wire, user_headers_to_wire};
    use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
    use bytes::{BufMut, BytesMut};
    use iggy_binary_protocol::WireUserHeaders;

    #[test]
    fn header_key_should_be_created_for_valid_value() {
        let value = "key-1";
        let header_key = HeaderKey::try_from(value);
        assert!(header_key.is_ok());
        let header_key = header_key.unwrap();
        assert_eq!(header_key.kind, HeaderKind::String);
        assert_eq!(header_key.as_str().unwrap(), value);
    }

    #[test]
    fn header_key_should_not_be_created_for_empty_value() {
        let value = "";
        let header_key = HeaderKey::try_from(value);
        assert!(header_key.is_err());
        let error = header_key.unwrap_err();
        assert_eq!(error.as_code(), IggyError::InvalidHeaderKey.as_code());

        let from_str_res = HeaderKey::from_str(value);
        assert!(from_str_res.is_err());
        assert_eq!(
            from_str_res.unwrap_err().as_code(),
            IggyError::InvalidHeaderKey.as_code()
        );

        let from_string_res = HeaderKey::try_from(value.to_string());
        assert!(from_string_res.is_err());
        assert_eq!(
            from_string_res.unwrap_err().as_code(),
            IggyError::InvalidHeaderKey.as_code()
        );

        let from_slice_res = HeaderKey::try_from([].as_slice());
        assert!(from_slice_res.is_err());
        assert_eq!(
            from_slice_res.unwrap_err().as_code(),
            IggyError::InvalidHeaderKey.as_code()
        );

        let from_vec_res = HeaderKey::try_from(Vec::<u8>::new());
        assert!(from_vec_res.is_err());
        assert_eq!(
            from_vec_res.unwrap_err().as_code(),
            IggyError::InvalidHeaderKey.as_code()
        );
    }

    #[test]
    fn header_key_should_not_be_created_for_too_long_value() {
        let value = "a".repeat(256);
        let header_key = HeaderKey::try_from(value.as_str());
        assert!(header_key.is_err());
        let error = header_key.unwrap_err();
        assert_eq!(error.as_code(), IggyError::InvalidHeaderKey.as_code());

        let from_str_res = HeaderKey::from_str(value.as_str());
        assert!(from_str_res.is_err());
        assert_eq!(
            from_str_res.unwrap_err().as_code(),
            IggyError::InvalidHeaderKey.as_code()
        );

        let from_string_res = HeaderKey::try_from(value);
        assert!(from_string_res.is_err());
        assert_eq!(
            from_string_res.unwrap_err().as_code(),
            IggyError::InvalidHeaderKey.as_code()
        );

        let from_slice_res = HeaderKey::try_from(vec![0u8; 256].as_slice());
        assert!(from_slice_res.is_err());
        assert_eq!(
            from_slice_res.unwrap_err().as_code(),
            IggyError::InvalidHeaderKey.as_code()
        );

        let from_vec_res = HeaderKey::try_from(vec![0u8; 256]);
        assert!(from_vec_res.is_err());
        assert_eq!(
            from_vec_res.unwrap_err().as_code(),
            IggyError::InvalidHeaderKey.as_code()
        );
    }

    #[test]
    fn header_key_should_be_created_from_int32() {
        let value = 12345i32;
        let header_key: HeaderKey = value.into();
        assert_eq!(header_key.kind, HeaderKind::Int32);
        assert_eq!(header_key.as_int32().unwrap(), value);
    }

    #[test]
    fn header_value_should_not_be_created_for_empty_value() {
        let header_value = HeaderValue::try_from([].as_slice());
        assert!(header_value.is_err());
        let error = header_value.unwrap_err();
        assert_eq!(error.as_code(), IggyError::InvalidHeaderValue.as_code());
    }

    #[test]
    fn header_value_should_not_be_created_for_too_long_value() {
        let value = b"a".repeat(256);
        let header_value = HeaderValue::try_from(value.as_slice());
        assert!(header_value.is_err());
        let error = header_value.unwrap_err();
        assert_eq!(error.as_code(), IggyError::InvalidHeaderValue.as_code());
    }

    #[test]
    fn header_value_should_be_created_from_raw_bytes() {
        let value = b"Value 1";
        let header_value = HeaderValue::try_from(value.as_slice());
        assert!(header_value.is_ok());
        assert_eq!(header_value.unwrap().value.as_ref(), value);
    }

    #[test]
    fn header_value_should_be_created_from_str() {
        let value = "Value 1";
        let header_value = HeaderValue::from_str(value);
        assert!(header_value.is_ok());
        let header_value = header_value.unwrap();
        assert_eq!(header_value.kind, HeaderKind::String);
        assert_eq!(header_value.value, value.as_bytes());
        assert_eq!(header_value.as_str().unwrap(), value);
    }

    #[test]
    fn header_value_should_be_created_from_bool() {
        let value = true;
        let header_value: HeaderValue = value.into();
        assert_eq!(header_value.kind, HeaderKind::Bool);
        assert_eq!(header_value.value.as_ref(), if value { [1] } else { [0] });
        assert_eq!(header_value.as_bool().unwrap(), value);
    }

    #[test]
    fn header_value_should_be_created_from_int8() {
        let value: i8 = 123;
        let header_value: HeaderValue = value.into();
        assert_eq!(header_value.kind, HeaderKind::Int8);
        assert_eq!(header_value.value.as_ref(), value.to_le_bytes());
        assert_eq!(header_value.as_int8().unwrap(), value);
    }

    #[test]
    fn header_value_should_be_created_from_int16() {
        let value: i16 = 12345;
        let header_value: HeaderValue = value.into();
        assert_eq!(header_value.kind, HeaderKind::Int16);
        assert_eq!(header_value.value.as_ref(), value.to_le_bytes());
        assert_eq!(header_value.as_int16().unwrap(), value);
    }

    #[test]
    fn header_value_should_be_created_from_int32() {
        let value: i32 = 123_456;
        let header_value: HeaderValue = value.into();
        assert_eq!(header_value.kind, HeaderKind::Int32);
        assert_eq!(header_value.value.as_ref(), value.to_le_bytes());
        assert_eq!(header_value.as_int32().unwrap(), value);
    }

    #[test]
    fn header_value_should_be_created_from_int64() {
        let value: i64 = 123_4567;
        let header_value: HeaderValue = value.into();
        assert_eq!(header_value.kind, HeaderKind::Int64);
        assert_eq!(header_value.value.as_ref(), value.to_le_bytes());
        assert_eq!(header_value.as_int64().unwrap(), value);
    }

    #[test]
    fn header_value_should_be_created_from_int128() {
        let value: i128 = 1234_5678;
        let header_value: HeaderValue = value.into();
        assert_eq!(header_value.kind, HeaderKind::Int128);
        assert_eq!(header_value.value.as_ref(), value.to_le_bytes());
        assert_eq!(header_value.as_int128().unwrap(), value);
    }

    #[test]
    fn header_value_should_be_created_from_uint8() {
        let value: u8 = 123;
        let header_value: HeaderValue = value.into();
        assert_eq!(header_value.kind, HeaderKind::Uint8);
        assert_eq!(header_value.value.as_ref(), value.to_le_bytes());
        assert_eq!(header_value.as_uint8().unwrap(), value);
    }

    #[test]
    fn header_value_should_be_created_from_uint16() {
        let value: u16 = 12345;
        let header_value: HeaderValue = value.into();
        assert_eq!(header_value.kind, HeaderKind::Uint16);
        assert_eq!(header_value.value.as_ref(), value.to_le_bytes());
        assert_eq!(header_value.as_uint16().unwrap(), value);
    }

    #[test]
    fn header_value_should_be_created_from_uint32() {
        let value: u32 = 123_456;
        let header_value: HeaderValue = value.into();
        assert_eq!(header_value.kind, HeaderKind::Uint32);
        assert_eq!(header_value.value.as_ref(), value.to_le_bytes());
        assert_eq!(header_value.as_uint32().unwrap(), value);
    }

    #[test]
    fn header_value_should_be_created_from_uint64() {
        let value: u64 = 123_4567;
        let header_value: HeaderValue = value.into();
        assert_eq!(header_value.kind, HeaderKind::Uint64);
        assert_eq!(header_value.value.as_ref(), value.to_le_bytes());
        assert_eq!(header_value.as_uint64().unwrap(), value);
    }

    #[test]
    fn header_value_should_be_created_from_uint128() {
        let value: u128 = 1234_5678;
        let header_value: HeaderValue = value.into();
        assert_eq!(header_value.kind, HeaderKind::Uint128);
        assert_eq!(header_value.value.as_ref(), value.to_le_bytes());
        assert_eq!(header_value.as_uint128().unwrap(), value);
    }

    #[test]
    fn header_value_should_be_created_from_float32() {
        let value: f32 = 123.01;
        let header_value: HeaderValue = value.into();
        assert_eq!(header_value.kind, HeaderKind::Float32);
        assert_eq!(header_value.value.as_ref(), value.to_le_bytes());
        assert_eq!(header_value.as_float32().unwrap(), value);
    }

    #[test]
    fn header_value_should_be_created_from_float64() {
        let value: f64 = 1234.01234;
        let header_value: HeaderValue = value.into();
        assert_eq!(header_value.kind, HeaderKind::Float64);
        assert_eq!(header_value.value.as_ref(), value.to_le_bytes());
        assert_eq!(header_value.as_float64().unwrap(), value);
    }

    #[test]
    fn to_string_value_for_string_kind() {
        let header_value = HeaderValue::from_str("Hello").unwrap();
        assert_eq!(header_value.to_string_value(), "Hello");
    }

    #[test]
    fn to_string_value_for_bool_kind() {
        let header_value: HeaderValue = true.into();
        assert_eq!(header_value.to_string_value(), "true");
    }

    #[test]
    fn to_string_value_for_int8_kind() {
        let header_value: HeaderValue = 123i8.into();
        assert_eq!(header_value.to_string_value(), "123");
    }

    #[test]
    fn to_string_value_for_int16_kind() {
        let header_value: HeaderValue = 12345i16.into();
        assert_eq!(header_value.to_string_value(), "12345");
    }

    #[test]
    fn to_string_value_for_int32_kind() {
        let header_value: HeaderValue = 123_456_i32.into();
        assert_eq!(header_value.to_string_value(), "123456");
    }

    #[test]
    fn to_string_value_for_int64_kind() {
        let header_value: HeaderValue = 123_456_789_i64.into();
        assert_eq!(header_value.to_string_value(), "123456789");
    }

    #[test]
    fn to_string_value_for_int128_kind() {
        let header_value: HeaderValue = 123_456_789_123_456_789_i128.into();
        assert_eq!(header_value.to_string_value(), "123456789123456789");
    }

    #[test]
    fn to_string_value_for_uint8_kind() {
        let header_value: HeaderValue = 123u8.into();
        assert_eq!(header_value.to_string_value(), "123");
    }

    #[test]
    fn to_string_value_for_uint16_kind() {
        let header_value: HeaderValue = 12345u16.into();
        assert_eq!(header_value.to_string_value(), "12345");
    }

    #[test]
    fn to_string_value_for_uint32_kind() {
        let header_value: HeaderValue = 123_456_u32.into();
        assert_eq!(header_value.to_string_value(), "123456");
    }

    #[test]
    fn to_string_value_for_uint64_kind() {
        let header_value: HeaderValue = 123_456_789_u64.into();
        assert_eq!(header_value.to_string_value(), "123456789");
    }

    #[test]
    fn to_string_value_for_uint128_kind() {
        let header_value: HeaderValue = 123_456_789_123_456_789_u128.into();
        assert_eq!(header_value.to_string_value(), "123456789123456789");
    }

    #[test]
    fn to_string_value_for_float32_kind() {
        let header_value: HeaderValue = 123.01f32.into();
        assert_eq!(header_value.to_string_value(), "123.01");
    }

    #[test]
    fn to_string_value_for_float64_kind() {
        let header_value: HeaderValue = 1234.01234f64.into();
        assert_eq!(header_value.to_string_value(), "1234.01234");
    }

    #[test]
    fn should_be_serialized_as_bytes() {
        let mut headers = BTreeMap::new();
        headers.insert(
            HeaderKey::try_from("key-1").unwrap(),
            HeaderValue::from_str("Value 1").unwrap(),
        );
        headers.insert(HeaderKey::try_from("key 1").unwrap(), 12345u64.into());
        headers.insert(HeaderKey::try_from("key_3").unwrap(), true.into());

        let bytes = user_headers_to_wire(&headers).into_bytes();

        let mut position = 0;
        let mut headers_count = 0;
        while position < bytes.len() {
            let key_kind = HeaderKind::from_code(bytes[position]).unwrap();
            position += 1;
            let key_length =
                u32::from_le_bytes(bytes[position..position + 4].try_into().unwrap()) as usize;
            position += 4;
            let key_value = bytes[position..position + key_length].to_vec();
            position += key_length;

            let value_kind = HeaderKind::from_code(bytes[position]).unwrap();
            position += 1;
            let value_length =
                u32::from_le_bytes(bytes[position..position + 4].try_into().unwrap()) as usize;
            position += 4;
            let value = bytes[position..position + value_length].to_vec();
            position += value_length;

            let key = HeaderKey {
                kind: key_kind,
                value: Bytes::from(key_value),
                _marker: PhantomData,
            };
            let header = headers.get(&key);
            assert!(header.is_some());
            let header = header.unwrap();
            assert_eq!(header.kind, value_kind);
            assert_eq!(header.value, value);
            headers_count += 1;
        }

        assert_eq!(headers_count, headers.len());
    }

    #[test]
    fn should_be_deserialized_from_bytes() {
        let mut headers = BTreeMap::new();
        headers.insert(
            HeaderKey::try_from("key-1").unwrap(),
            HeaderValue::from_str("Value 1").unwrap(),
        );
        headers.insert(HeaderKey::try_from("key 2").unwrap(), 12345u64.into());
        headers.insert(HeaderKey::try_from("key_3").unwrap(), true.into());

        let mut bytes = BytesMut::new();
        for (key, value) in &headers {
            bytes.put_u8(key.kind.as_code());
            bytes.put_u32_le(u32::try_from(key.value.len()).unwrap());
            bytes.put_slice(&key.value);
            bytes.put_u8(value.kind.as_code());
            bytes.put_u32_le(u32::try_from(value.value.len()).unwrap());
            bytes.put_slice(&value.value);
        }

        let frozen = bytes.freeze();
        let wire = WireUserHeaders::from_slice(&frozen).unwrap();
        let deserialized_headers = user_headers_from_wire(&wire);

        assert!(deserialized_headers.is_ok());
        let deserialized_headers = deserialized_headers.unwrap();
        assert_eq!(deserialized_headers.len(), headers.len());

        for (key, value) in &headers {
            let deserialized_value = deserialized_headers.get(key);
            assert!(deserialized_value.is_some());
            let deserialized_value = deserialized_value.unwrap();
            assert_eq!(deserialized_value.kind, value.kind);
            assert_eq!(deserialized_value.value, value.value);
        }
    }

    #[test]
    fn should_serialize_and_deserialize_typed_keys() {
        let mut headers = BTreeMap::new();
        headers.insert(
            123i32.into(),
            HeaderValue::from_str("Value for int key").unwrap(),
        );
        headers.insert(999u64.into(), true.into());

        let bytes = user_headers_to_wire(&headers).into_bytes();
        let wire = WireUserHeaders::from_slice(&bytes).unwrap();
        let deserialized = user_headers_from_wire(&wire).unwrap();

        assert_eq!(deserialized.len(), headers.len());
        for (key, value) in &headers {
            let deserialized_value = deserialized.get(key);
            assert!(deserialized_value.is_some());
            let deserialized_value = deserialized_value.unwrap();
            assert_eq!(deserialized_value.kind, value.kind);
            assert_eq!(deserialized_value.value, value.value);
        }
    }

    #[test]
    fn header_value_should_be_created_from_vec_u8() {
        let value = vec![1u8, 2, 3, 4, 5];
        let header_value = HeaderValue::try_from(value.clone());
        assert!(header_value.is_ok());
        let header_value = header_value.unwrap();
        assert_eq!(header_value.kind, HeaderKind::Raw);
        assert_eq!(header_value.value.as_ref(), value.as_slice());
        assert_eq!(header_value.as_raw().unwrap(), value.as_slice());
    }

    #[test]
    fn header_value_should_not_be_created_from_empty_vec_u8() {
        let value: Vec<u8> = vec![];
        let header_value = HeaderValue::try_from(value);
        assert!(header_value.is_err());
        let error = header_value.unwrap_err();
        assert_eq!(error.as_code(), IggyError::InvalidHeaderValue.as_code());
    }

    #[test]
    fn header_value_should_not_be_created_from_too_long_vec_u8() {
        let value: Vec<u8> = vec![0u8; 256];
        let header_value = HeaderValue::try_from(value);
        assert!(header_value.is_err());
        let error = header_value.unwrap_err();
        assert_eq!(error.as_code(), IggyError::InvalidHeaderValue.as_code());
    }

    #[test]
    fn header_key_should_be_created_from_vec_u8() {
        let value = vec![1u8, 2, 3, 4];
        let header_key = HeaderKey::try_from(value.clone());
        assert!(header_key.is_ok());
        let header_key = header_key.unwrap();
        assert_eq!(header_key.kind, HeaderKind::Raw);
        assert_eq!(header_key.value.as_ref(), value.as_slice());
    }

    #[test]
    fn header_value_should_convert_to_bool() {
        let header_value: HeaderValue = true.into();
        let extracted: bool = header_value.try_into().unwrap();
        assert!(extracted);
    }

    #[test]
    fn header_value_should_convert_to_i8() {
        let header_value: HeaderValue = 42i8.into();
        let extracted: i8 = header_value.try_into().unwrap();
        assert_eq!(extracted, 42);
    }

    #[test]
    fn header_value_should_convert_to_i16() {
        let header_value: HeaderValue = 1234i16.into();
        let extracted: i16 = header_value.try_into().unwrap();
        assert_eq!(extracted, 1234);
    }

    #[test]
    fn header_value_should_convert_to_i32() {
        let header_value: HeaderValue = 123_456_i32.into();
        let extracted: i32 = header_value.try_into().unwrap();
        assert_eq!(extracted, 123_456);
    }

    #[test]
    fn header_value_should_convert_to_i64() {
        let header_value: HeaderValue = 123_456_789_i64.into();
        let extracted: i64 = header_value.try_into().unwrap();
        assert_eq!(extracted, 123_456_789);
    }

    #[test]
    fn header_value_should_convert_to_i128() {
        let header_value: HeaderValue = 123_456_789_123_456_789_i128.into();
        let extracted: i128 = header_value.try_into().unwrap();
        assert_eq!(extracted, 123_456_789_123_456_789);
    }

    #[test]
    fn header_value_should_convert_to_u8() {
        let header_value: HeaderValue = 42u8.into();
        let extracted: u8 = header_value.try_into().unwrap();
        assert_eq!(extracted, 42);
    }

    #[test]
    fn header_value_should_convert_to_u16() {
        let header_value: HeaderValue = 1234u16.into();
        let extracted: u16 = header_value.try_into().unwrap();
        assert_eq!(extracted, 1234);
    }

    #[test]
    fn header_value_should_convert_to_u32() {
        let header_value: HeaderValue = 123_456_u32.into();
        let extracted: u32 = header_value.try_into().unwrap();
        assert_eq!(extracted, 123_456);
    }

    #[test]
    fn header_value_should_convert_to_u64() {
        let header_value: HeaderValue = 123_456_789_u64.into();
        let extracted: u64 = header_value.try_into().unwrap();
        assert_eq!(extracted, 123_456_789);
    }

    #[test]
    fn header_value_should_convert_to_u128() {
        let header_value: HeaderValue = 123_456_789_123_456_789_u128.into();
        let extracted: u128 = header_value.try_into().unwrap();
        assert_eq!(extracted, 123_456_789_123_456_789);
    }

    #[test]
    fn header_value_should_convert_to_f32() {
        let header_value: HeaderValue = 123.5f32.into();
        let extracted: f32 = header_value.try_into().unwrap();
        assert_eq!(extracted, 123.5);
    }

    #[test]
    fn header_value_should_convert_to_f64() {
        let header_value: HeaderValue = 1234.5678f64.into();
        let extracted: f64 = header_value.try_into().unwrap();
        assert_eq!(extracted, 1234.5678);
    }

    #[test]
    fn header_value_should_convert_to_string() {
        let header_value = HeaderValue::try_from("hello").unwrap();
        let extracted: String = header_value.try_into().unwrap();
        assert_eq!(extracted, "hello");
    }

    #[test]
    fn header_value_should_convert_to_vec_u8() {
        let header_value = HeaderValue::try_from(vec![1u8, 2, 3]).unwrap();
        let extracted: Vec<u8> = header_value.try_into().unwrap();
        assert_eq!(extracted, vec![1u8, 2, 3]);
    }

    #[test]
    fn header_value_should_fail_conversion_with_wrong_kind() {
        let header_value: HeaderValue = 42i32.into();
        let result: Result<u64, _> = header_value.try_into();
        assert!(result.is_err());
    }

    #[test]
    fn header_value_ref_should_convert_to_i32() {
        let value = 123_456_i32;
        let header_value: HeaderValue = value.into();
        let extracted: i32 = (&header_value).try_into().unwrap();
        assert_eq!(extracted, value);
        assert_eq!(header_value.as_int32().unwrap(), value);
    }

    #[test]
    fn to_string_value_handles_malformed_int32() {
        let field = HeaderField::<ValueMarker> {
            kind: HeaderKind::Int32,
            value: Bytes::from(vec![1, 2, 3]), // 3 bytes, needs 4
            _marker: PhantomData,
        };
        assert_eq!(field.to_string_value(), "<malformed int32>");
    }

    #[test]
    fn as_bool_returns_error_on_empty_value() {
        let field = HeaderField::<ValueMarker> {
            kind: HeaderKind::Bool,
            value: Bytes::new(),
            _marker: PhantomData,
        };
        assert!(field.as_bool().is_err());
    }

    #[test]
    fn as_uint8_returns_error_on_empty_value() {
        let field = HeaderField::<ValueMarker> {
            kind: HeaderKind::Uint8,
            value: Bytes::new(),
            _marker: PhantomData,
        };
        assert!(field.as_uint8().is_err());
    }

    #[test]
    fn from_bytes_returns_error_on_truncated_input() {
        let mut bytes = BytesMut::new();
        bytes.put_u8(2); // key_kind = String
        bytes.put_u32_le(100); // key_len = 100 (lie!)
        bytes.put_slice(b"abc"); // only 3 bytes of key data

        let result = WireUserHeaders::from_slice(&bytes.freeze());
        assert!(result.is_err());
    }

    #[test]
    fn display_handles_malformed_data() {
        let field = HeaderField::<ValueMarker> {
            kind: HeaderKind::Float64,
            value: Bytes::from(vec![1, 2]), // 2 bytes, needs 8
            _marker: PhantomData,
        };
        let display = format!("{field}");
        assert!(display.contains("<malformed float64>"));
    }

    #[test]
    fn from_bytes_returns_error_on_wrong_size_for_fixed_type() {
        let mut bytes = BytesMut::new();
        // Key: Int32 with correct size
        bytes.put_u8(6); // key_kind = Int32
        bytes.put_u32_le(4); // key_len = 4 (correct)
        bytes.put_slice(&42i32.to_le_bytes());
        // Value: Int16 with wrong size
        bytes.put_u8(5); // value_kind = Int16
        bytes.put_u32_le(4); // value_len = 4 (wrong, should be 2)
        bytes.put_slice(&[1, 2, 3, 4]);

        let frozen = bytes.freeze();
        let wire = WireUserHeaders::from_slice(&frozen).unwrap();
        let result = user_headers_from_wire(&wire);
        assert!(result.is_err());
    }

    #[test]
    fn from_bytes_returns_error_on_truncated_value_length() {
        let mut bytes = BytesMut::new();
        // Key: String
        bytes.put_u8(2); // key_kind = String
        bytes.put_u32_le(3); // key_len = 3
        bytes.put_slice(b"abc");
        // Value kind but no length bytes
        bytes.put_u8(6); // value_kind = Int32
        // Missing value length bytes

        let result = WireUserHeaders::from_slice(&bytes.freeze());
        assert!(result.is_err());
    }

    #[test]
    fn to_string_value_handles_empty_bool() {
        let field = HeaderField::<ValueMarker> {
            kind: HeaderKind::Bool,
            value: Bytes::new(),
            _marker: PhantomData,
        };
        assert_eq!(field.to_string_value(), "<malformed bool>");
    }

    #[test]
    fn header_key_from_raw_rejects_empty_and_oversized_and_wrong_size() {
        assert_eq!(
            HeaderKey::from_raw(HeaderKind::String, b"")
                .unwrap_err()
                .as_code(),
            IggyError::InvalidHeaderKey.as_code()
        );
        assert_eq!(
            HeaderKey::from_raw(HeaderKind::String, &[0u8; 256])
                .unwrap_err()
                .as_code(),
            IggyError::InvalidHeaderKey.as_code()
        );
        assert_eq!(
            HeaderKey::from_raw(HeaderKind::Int32, &[1, 2])
                .unwrap_err()
                .as_code(),
            IggyError::InvalidHeaderKey.as_code()
        );
    }

    #[test]
    fn header_value_from_raw_rejects_empty_and_oversized_and_wrong_size() {
        assert_eq!(
            HeaderValue::from_raw(HeaderKind::Raw, b"")
                .unwrap_err()
                .as_code(),
            IggyError::InvalidHeaderValue.as_code()
        );
        assert_eq!(
            HeaderValue::from_raw(HeaderKind::Raw, &[0u8; 256])
                .unwrap_err()
                .as_code(),
            IggyError::InvalidHeaderValue.as_code()
        );
        assert_eq!(
            HeaderValue::from_raw(HeaderKind::Int32, &[1, 2])
                .unwrap_err()
                .as_code(),
            IggyError::InvalidHeaderValue.as_code()
        );
    }

    #[test]
    fn header_key_from_raw_bytes_accepts_valid_and_rejects_invalid() {
        let valid = HeaderKey::from_raw_bytes(HeaderKind::String, Bytes::from_static(b"my-key"));
        assert!(valid.is_ok());
        let key = valid.unwrap();
        assert_eq!(key.as_str().unwrap(), "my-key");
        assert_eq!(key.value(), Bytes::from_static(b"my-key"));

        assert_eq!(
            HeaderKey::from_raw_bytes(HeaderKind::String, Bytes::new())
                .unwrap_err()
                .as_code(),
            IggyError::InvalidHeaderKey.as_code()
        );
        assert_eq!(
            HeaderKey::from_raw_bytes(HeaderKind::String, Bytes::copy_from_slice(&[0u8; 256]))
                .unwrap_err()
                .as_code(),
            IggyError::InvalidHeaderKey.as_code()
        );
        assert_eq!(
            HeaderKey::from_raw_bytes(HeaderKind::Int32, Bytes::from_static(&[1, 2]))
                .unwrap_err()
                .as_code(),
            IggyError::InvalidHeaderKey.as_code()
        );
    }

    #[test]
    fn header_value_from_raw_bytes_accepts_valid_and_rejects_invalid() {
        let valid = HeaderValue::from_raw_bytes(
            HeaderKind::Int32,
            Bytes::copy_from_slice(&42i32.to_le_bytes()),
        );
        assert!(valid.is_ok());
        let value = valid.unwrap();
        assert_eq!(value.as_int32().unwrap(), 42);

        assert_eq!(
            HeaderValue::from_raw_bytes(HeaderKind::Raw, Bytes::new())
                .unwrap_err()
                .as_code(),
            IggyError::InvalidHeaderValue.as_code()
        );
        assert_eq!(
            HeaderValue::from_raw_bytes(HeaderKind::Raw, Bytes::copy_from_slice(&[0u8; 256]))
                .unwrap_err()
                .as_code(),
            IggyError::InvalidHeaderValue.as_code()
        );
        assert_eq!(
            HeaderValue::from_raw_bytes(HeaderKind::Int32, Bytes::from_static(&[1, 2]))
                .unwrap_err()
                .as_code(),
            IggyError::InvalidHeaderValue.as_code()
        );
    }

    #[test]
    fn deserialize_header_field_validates_value() {
        // Valid string header
        let valid_json = serde_json::json!({
            "kind": "string",
            "value": "aGVsbG8=" // "hello"
        });
        let key: Result<HeaderKey, _> = serde_json::from_value(valid_json.clone());
        assert!(key.is_ok());
        let val: Result<HeaderValue, _> = serde_json::from_value(valid_json);
        assert!(val.is_ok());

        // Empty value rejected
        let empty_json = serde_json::json!({
            "kind": "raw",
            "value": ""
        });
        let key_err: Result<HeaderKey, _> = serde_json::from_value(empty_json.clone());
        assert!(key_err.is_err());
        assert!(
            key_err
                .unwrap_err()
                .to_string()
                .contains("Invalid header key")
        );

        let val_err: Result<HeaderValue, _> = serde_json::from_value(empty_json);
        assert!(val_err.is_err());
        assert!(
            val_err
                .unwrap_err()
                .to_string()
                .contains("Invalid header value")
        );

        // Wrong size for fixed-size kind rejected (int32 needs 4 bytes, got 1)
        let wrong_size_json = serde_json::json!({
            "kind": "int32",
            "value": "AQ==" // 1 byte [1]
        });
        let key_err: Result<HeaderKey, _> = serde_json::from_value(wrong_size_json.clone());
        assert!(key_err.is_err());
        assert!(
            key_err
                .unwrap_err()
                .to_string()
                .contains("Invalid header key")
        );

        let val_err: Result<HeaderValue, _> = serde_json::from_value(wrong_size_json);
        assert!(val_err.is_err());
        assert!(
            val_err
                .unwrap_err()
                .to_string()
                .contains("Invalid header value")
        );

        // Oversized (> 255 bytes) rejected
        let oversized_b64 = BASE64.encode([0u8; 256]);
        let oversized_json = serde_json::json!({
            "kind": "string",
            "value": oversized_b64
        });
        let key_err: Result<HeaderKey, _> = serde_json::from_value(oversized_json.clone());
        assert!(key_err.is_err());
        let val_err: Result<HeaderValue, _> = serde_json::from_value(oversized_json);
        assert!(val_err.is_err());
    }

    #[test]
    fn deserialize_header_entry_validates_key_and_value() {
        // Valid entry
        let valid_entry = serde_json::json!({
            "key": { "kind": "string", "value": "a2V5" },
            "value": { "kind": "int32", "value": "AQAAAA==" }
        });
        let entry: Result<HeaderEntry, _> = serde_json::from_value(valid_entry);
        assert!(entry.is_ok());

        // Malformed key
        let malformed_key = serde_json::json!({
            "key": { "kind": "int32", "value": "AQ==" },
            "value": { "kind": "string", "value": "dmFs" }
        });
        let entry: Result<HeaderEntry, _> = serde_json::from_value(malformed_key);
        assert!(entry.is_err());
        assert!(
            entry
                .unwrap_err()
                .to_string()
                .contains("Invalid header key")
        );

        // Malformed value
        let malformed_value = serde_json::json!({
            "key": { "kind": "string", "value": "a2V5" },
            "value": { "kind": "int32", "value": "AQ==" }
        });
        let entry: Result<HeaderEntry, _> = serde_json::from_value(malformed_value);
        assert!(entry.is_err());
        assert!(
            entry
                .unwrap_err()
                .to_string()
                .contains("Invalid header value")
        );
    }
}
