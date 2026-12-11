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

use crate::Sizeable;
use crate::Validatable;
use crate::error::IggyError;
use crate::utils::byte_size::IggyByteSize;
use serde::{Deserialize, Serialize};
use serde_with::base64::Base64;
use serde_with::serde_as;
use std::borrow::Cow;
use std::fmt::Display;
use std::str::FromStr;

/// `Identifier` represents the unique identifier of the resources such as stream, topic, partition, user etc.
/// It consists of the following fields:
/// - `kind`: the kind of the identifier.
/// - `length`: the length of the identifier payload.
/// - `value`: the binary value of the identifier payload.
#[serde_as]
#[derive(Debug, Serialize, Deserialize, PartialEq, Clone, Eq, Hash)]
pub struct Identifier {
    /// The kind of the identifier.
    pub kind: IdKind,
    /// The length of the identifier payload.
    #[serde(skip)]
    pub length: u8,
    /// The binary value of the identifier payload, max length is 255 bytes.
    #[serde_as(as = "Base64")]
    pub value: Vec<u8>,
}

/// `IdKind` represents the kind of the identifier.
#[derive(Debug, Serialize, Deserialize, PartialEq, Default, Copy, Clone, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum IdKind {
    /// The identifier is numeric.
    #[default]
    Numeric,
    /// The identifier is string.
    String,
}

impl Default for Identifier {
    fn default() -> Self {
        Self {
            kind: IdKind::default(),
            length: 4,
            value: 0u32.to_le_bytes().to_vec(),
        }
    }
}

impl Validatable<IggyError> for Identifier {
    fn validate(&self) -> Result<(), IggyError> {
        if self.length == 0 {
            return Err(IggyError::InvalidIdentifier);
        }

        if self.value.is_empty() {
            return Err(IggyError::InvalidIdentifier);
        }

        #[expect(
            clippy::cast_possible_truncation,
            reason = "the constructors bound the value to 255 bytes, a hand-built longer value wraps here"
        )]
        if self.length != self.value.len() as u8 {
            return Err(IggyError::InvalidIdentifier);
        }

        if self.kind == IdKind::Numeric && self.length != 4 {
            return Err(IggyError::InvalidIdentifier);
        }

        Ok(())
    }
}

impl Identifier {
    /// Returns the numeric value of the identifier.
    ///
    /// # Errors
    ///
    /// `InvalidIdentifier` when the identifier is not numeric or its value is
    /// not 4 bytes.
    pub fn get_u32_value(&self) -> Result<u32, IggyError> {
        if self.kind != IdKind::Numeric {
            return Err(IggyError::InvalidIdentifier);
        }

        if self.length != 4 {
            return Err(IggyError::InvalidIdentifier);
        }

        <[u8; 4]>::try_from(self.value.as_slice())
            .map(u32::from_le_bytes)
            .map_err(|_| IggyError::InvalidIdentifier)
    }

    /// Returns the string value of the identifier.
    ///
    /// # Errors
    ///
    /// `InvalidIdentifier` when the identifier is not a string.
    pub fn get_string_value(&self) -> Result<String, IggyError> {
        self.get_cow_str_value().map(|cow| cow.to_string())
    }

    /// Returns the `Cow<str>` value of the identifier.
    ///
    /// # Errors
    ///
    /// `InvalidIdentifier` when the identifier is not a string.
    pub fn get_cow_str_value(&self) -> Result<Cow<'_, str>, IggyError> {
        if self.kind != IdKind::String {
            return Err(IggyError::InvalidIdentifier);
        }

        Ok(String::from_utf8_lossy(&self.value))
    }

    /// Returns the string representation of the identifier.
    #[must_use]
    pub fn as_string(&self) -> String {
        self.as_cow_str().to_string()
    }

    /// Returns the `Cow<str>` representation of the identifier.
    ///
    /// # Panics
    ///
    /// Panics for a numeric identifier whose `length` or value is not 4
    /// bytes, such as one that serde read, since serde skips `length`.
    #[must_use]
    #[expect(
        clippy::unwrap_used,
        reason = "the public signature has no error path, and the constructors make a numeric identifier 4 bytes long"
    )]
    pub fn as_cow_str(&self) -> Cow<'_, str> {
        match self.kind {
            IdKind::Numeric => Cow::Owned(self.get_u32_value().unwrap().to_string()),
            IdKind::String => self.get_cow_str_value().unwrap(),
        }
    }

    /// Creates a new identifier from the given identifier.
    #[must_use]
    pub fn from_identifier(identifier: &Self) -> Self {
        Self {
            kind: identifier.kind,
            length: identifier.length,
            value: identifier.value.clone(),
        }
    }

    /// Creates a new identifier from the given string value, either numeric or string.
    ///
    /// # Errors
    ///
    /// `InvalidIdentifier` when the value is empty or longer than 255 bytes.
    pub fn from_str_value(value: &str) -> Result<Self, IggyError> {
        let length = value.len();
        if length == 0 || length > 255 {
            return Err(IggyError::InvalidIdentifier);
        }

        value
            .parse::<u32>()
            .map_or_else(|_| Self::named(value), Self::numeric)
    }

    /// Creates a new identifier from the given numeric value.
    ///
    /// Zero is a valid id: consumer groups are 0-based, and server-side slab
    /// keys start at 0 (`Identifier::numeric(slab_key)` must never fail).
    ///
    /// # Errors
    ///
    /// None: every `u32` is a valid numeric identifier.
    pub fn numeric(value: u32) -> Result<Self, IggyError> {
        Ok(Self {
            kind: IdKind::Numeric,
            length: 4,
            value: value.to_le_bytes().to_vec(),
        })
    }

    /// Creates a new identifier from the given string value.
    ///
    /// # Errors
    ///
    /// `InvalidIdentifier` when the value is empty or longer than 255 bytes.
    pub fn named(value: &str) -> Result<Self, IggyError> {
        let length = u8::try_from(value.len()).map_err(|_| IggyError::InvalidIdentifier)?;
        if length == 0 {
            return Err(IggyError::InvalidIdentifier);
        }

        Ok(Self {
            kind: IdKind::String,
            length,
            value: value.as_bytes().to_vec(),
        })
    }

    /// Creates identifier from raw bytes
    ///
    /// # Errors
    ///
    /// `InvalidIdentifier` when the bytes are short, name no kind, or hold
    /// no valid identifier.
    pub fn from_raw_bytes(bytes: &[u8]) -> Result<Self, IggyError> {
        let kind = IdKind::from_code(*bytes.first().ok_or(IggyError::InvalidIdentifier)?)?;
        let length = *bytes.get(1).ok_or(IggyError::InvalidIdentifier)?;
        let value = bytes
            .get(2..2 + length as usize)
            .ok_or(IggyError::InvalidIdentifier)?
            .to_vec();

        let identifier = Self {
            kind,
            length,
            value,
        };
        identifier.validate()?;
        Ok(identifier)
    }

    /// Maximum size of the Identifier struct
    #[must_use]
    pub const fn maximum_byte_size() -> usize {
        2 + 255
    }
}

impl Sizeable for Identifier {
    fn get_size_bytes(&self) -> IggyByteSize {
        IggyByteSize::from(u64::from(self.length) + 2)
    }
}

impl IdKind {
    /// Returns the code of the identifier kind.
    #[must_use]
    pub const fn as_code(&self) -> u8 {
        match self {
            Self::Numeric => 1,
            Self::String => 2,
        }
    }

    /// Returns the identifier kind from the code.
    ///
    /// # Errors
    ///
    /// `InvalidIdentifier` for a code other than 1 or 2.
    pub const fn from_code(code: u8) -> Result<Self, IggyError> {
        match code {
            1 => Ok(Self::Numeric),
            2 => Ok(Self::String),
            _ => Err(IggyError::InvalidIdentifier),
        }
    }
}

impl FromStr for IdKind {
    type Err = IggyError;
    fn from_str(input: &str) -> Result<Self, Self::Err> {
        match input {
            "n" | "numeric" => Ok(Self::Numeric),
            "s" | "string" => Ok(Self::String),
            _ => Err(IggyError::InvalidIdentifier),
        }
    }
}

impl FromStr for Identifier {
    type Err = IggyError;
    fn from_str(input: &str) -> Result<Self, Self::Err> {
        if let Ok(value) = input.parse::<u32>() {
            return Self::numeric(value);
        }

        let identifier = Self::named(input)?;
        identifier.validate()?;
        Ok(identifier)
    }
}

impl TryFrom<u32> for Identifier {
    type Error = IggyError;
    fn try_from(value: u32) -> Result<Self, Self::Error> {
        Self::numeric(value)
    }
}

impl TryFrom<String> for Identifier {
    type Error = IggyError;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::from_str(&value)
    }
}

impl TryFrom<&str> for Identifier {
    type Error = IggyError;
    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::from_str(value)
    }
}

impl Display for Identifier {
    #[expect(
        clippy::unwrap_used,
        reason = "the constructors make a numeric value 4 bytes long, a hand-built value of another size panics here"
    )]
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.kind {
            IdKind::Numeric => write!(
                f,
                "{}",
                u32::from_le_bytes(self.value.as_slice().try_into().unwrap())
            ),
            IdKind::String => write!(f, "{}", String::from_utf8_lossy(&self.value)),
        }
    }
}

impl Display for IdKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Numeric => write!(f, "numeric"),
            Self::String => write!(f, "string"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::hash::{BuildHasher, RandomState};

    #[test]
    fn equal_identifiers_should_hash_equally() {
        let state = RandomState::new();
        let named = Identifier::named("orders").unwrap();
        let mut named_bytes = vec![named.kind.as_code(), named.length];
        named_bytes.extend_from_slice(&named.value);
        for (left, right) in [
            (
                Identifier::numeric(7).unwrap(),
                Identifier::from_str("7").unwrap(),
            ),
            (named, Identifier::from_raw_bytes(&named_bytes).unwrap()),
        ] {
            assert_eq!(left, right);
            assert_eq!(state.hash_one(&left), state.hash_one(&right));
        }
    }

    #[test]
    fn malformed_identifier_should_miss_a_map_without_panicking() {
        let id = Identifier::numeric(7).unwrap();
        let set = HashSet::from([id.clone()]);
        // serde skips the length, so it reads back as 0.
        let read_back: Identifier =
            serde_json::from_str(&serde_json::to_string(&id).unwrap()).unwrap();
        let short = Identifier {
            kind: IdKind::Numeric,
            length: 4,
            value: vec![7, 0, 0],
        };
        for malformed in [read_back, short] {
            assert!(malformed.validate().is_err(), "{malformed:?}");
            assert!(!set.contains(&malformed), "{malformed:?}");
        }
    }

    #[test]
    fn numeric_identifier_with_a_value_of_another_size_should_fail_to_read_without_panicking() {
        let short = Identifier {
            kind: IdKind::Numeric,
            length: 4,
            value: vec![7, 0, 0],
        };

        assert_eq!(short.get_u32_value(), Err(IggyError::InvalidIdentifier));
        assert_eq!(Identifier::numeric(7).unwrap().get_u32_value(), Ok(7));
    }

    #[test]
    fn identifier_with_a_value_of_greater_than_zero_should_be_valid() {
        assert!(Identifier::numeric(1).is_ok());
    }

    #[test]
    fn identifier_with_a_value_of_zero_should_be_valid() {
        // 0-based consumer group ids and slab keys go over the wire as
        // numeric identifiers; rejecting zero would break both.
        assert!(Identifier::numeric(0).is_ok());
    }

    #[test]
    fn identifier_with_a_value_of_non_empty_string_should_be_valid() {
        assert!(Identifier::named("test").is_ok());
    }

    #[test]
    fn identifier_with_a_value_of_empty_string_should_be_invalid() {
        assert!(Identifier::named("").is_err());
    }

    #[test]
    fn identifier_with_a_value_of_string_greater_than_255_chars_should_be_invalid() {
        assert!(Identifier::named(&"a".repeat(256)).is_err());
    }

    #[test]
    fn from_raw_bytes_should_fail_on_empty_input() {
        assert!(Identifier::from_raw_bytes(&[]).is_err());
    }

    #[test]
    fn from_raw_bytes_should_fail_on_truncated_input() {
        let id = Identifier::numeric(42).unwrap();
        let mut full = vec![id.kind.as_code(), id.length];
        full.extend_from_slice(&id.value);
        for i in 0..full.len() - 1 {
            assert!(
                Identifier::from_raw_bytes(&full[..i]).is_err(),
                "expected error for truncation at byte {i}"
            );
        }
    }

    #[test]
    fn from_raw_bytes_should_fail_on_corrupted_length() {
        assert!(Identifier::from_raw_bytes(&[1, 255, 0, 0]).is_err());
    }

    #[test]
    fn numeric_id_should_be_converted_into_identifier_using_trait() {
        let id = 1;
        let identifier: Identifier = id.try_into().unwrap();
        assert_eq!(identifier.kind, IdKind::Numeric);
        assert_eq!(identifier.length, 4);
        assert_eq!(identifier.value, id.to_le_bytes().to_vec());
    }

    #[test]
    fn string_id_should_be_converted_into_identifier_using_trait() {
        let id = "test";
        let identifier: Identifier = id.try_into().unwrap();
        assert_eq!(identifier.kind, IdKind::String);
        assert_eq!(identifier.length, 4);
        assert_eq!(identifier.value, id.as_bytes().to_vec());
    }
}
