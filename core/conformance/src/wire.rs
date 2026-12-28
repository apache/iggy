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

//! The u64 values of the agent protocol, which travel as decimal text.
//!
//! JavaScript and PHP round a JSON number above 2^53, so both sides of the
//! protocol write every u64 of an argument or a result as decimal text. Test
//! files and captures keep a u64 as a number: the orchestrator turns the
//! arguments of a call into text before it sends them, and the text of an
//! answer into numbers before it judges the answer. Each form names its u64
//! fields here, and every agent uses the same names.

use serde::de::{self, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::Value;
use std::fmt;
use std::str::FromStr;

/// The u64 fields of the canonical result forms in `canonical.rs`.
pub const RESULT_FIELDS: [&str; 24] = [
    "available_memory",
    "checksum",
    "created_at",
    "current_offset",
    "expiry_at",
    "free_disk_space",
    "hits",
    "memory_usage",
    "messages_count",
    "messages_size_bytes",
    "misses",
    "offset",
    "open_files_count",
    "open_files_limit",
    "origin_timestamp",
    "read_bytes",
    "run_time",
    "size_bytes",
    "start_time",
    "stored_offset",
    "timestamp",
    "total_disk_space",
    "total_memory",
    "written_bytes",
];

/// The u64 fields of the metadata changes form. Its u128 fields are already
/// text, as 32 hex characters.
pub const METADATA_FIELDS: [&str; 12] = [
    "created_at",
    "expiry",
    "head_op",
    "oldest_op",
    "op",
    "requested_op",
    "retained_since",
    "session",
    "stream_created_op",
    "timestamp",
    "topic_created_op",
    "user_created_at",
];

/// The u64 fields of the cluster scaling forms (`ClusterMembers`,
/// `ClusterOperation`, `ClusterMutation`). `u128` fields (`cluster_id`,
/// `request_id`, `storage_incarnation`, `bound_incarnation`, and
/// `placement.stop.incarnation`) already serialize as 32 hex characters.
pub const CLUSTER_SCALING_FIELDS: [&str; 35] = [
    "active_operation",
    "age",
    "answer_age",
    "barrier_op",
    "blocked_group",
    "commit",
    "configuration_epoch",
    "confirm_op",
    "created_at",
    "created_revision",
    "cut_op",
    "decided_op",
    "expires_at",
    "groups_crossed",
    "groups_remaining",
    "groups_total",
    "incarnation",
    "last_progress_op",
    "moves_abandoned",
    "moves_completed",
    "moves_started",
    "namespace",
    "operation_id",
    "operation_revision",
    "remaining_bytes",
    "remaining_entries",
    "reserved_bytes",
    "reserved_entries",
    "revision",
    "served_at",
    "start_offset",
    "target_epoch",
    "updated_op",
    "used_bytes",
    "used_entries",
];

/// The u64 arguments of the methods in `api.rs`. `expiry`, `message_expiry`
/// and `max_topic_size` also take a keyword, which stays as it is.
pub const ARGUMENT_FIELDS: [&str; 11] = [
    "deadline_ms",
    "expected_revision",
    "expires_at_us",
    "expiry",
    "max_topic_size",
    "max_wait_ms",
    "message_expiry",
    "offset",
    "operation",
    "operation_id",
    "timestamp",
];

/// Maps whose keys a user picks, so a key there never names a u64 field.
const USER_MAPS: [&str; 2] = ["headers", "options"];

/// Paths whose field name matches a u64 field elsewhere but holds 32-hex text.
/// `ClusterNodeStop::Removed::incarnation` is a `StorageIncarnation` while
/// `ClusterActivationBlocker::incarnation` is a `u64`.
const HEX_FIELD_PATHS: [&str; 1] = [".placement.stop.incarnation"];

/// Turns every number at one of `fields` into decimal text, as an agent
/// writes it.
pub fn to_text(value: &mut Value, fields: &[&str]) {
    match value {
        Value::Object(map) => {
            for (key, field) in map.iter_mut() {
                if USER_MAPS.contains(&key.as_str()) {
                    continue;
                }
                if fields.contains(&key.as_str())
                    && let Value::Number(number) = field
                {
                    *field = Value::String(number.to_string());
                    continue;
                }
                to_text(field, fields);
            }
        }
        Value::Array(items) => {
            for item in items {
                to_text(item, fields);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
}

/// A u64 field of an answer that is not decimal text.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WireError {
    #[error("{path} is the number {number}, and a u64 travels as decimal text")]
    Number { path: String, number: String },
    #[error("{path}: {source}")]
    Text { path: String, source: TextError },
}

/// Text that is not the decimal form of a u64.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TextError {
    #[error("{0:?} is not decimal text of a u64")]
    NotDecimal(String),
    #[error("{0:?} does not fit in a u64")]
    TooLarge(String),
}

/// Turns the decimal text at each of `fields` back into a number.
///
/// # Errors
///
/// Fails on a number at one of `fields`, because an agent must write it as
/// text, and on text that is not a u64.
pub fn to_numbers(value: &mut Value, fields: &[&str]) -> Result<(), WireError> {
    to_numbers_at(value, fields, "")
}

fn to_numbers_at(value: &mut Value, fields: &[&str], path: &str) -> Result<(), WireError> {
    match value {
        Value::Object(map) => {
            for (key, field) in map.iter_mut() {
                if USER_MAPS.contains(&key.as_str()) {
                    continue;
                }
                let at = format!("{path}.{key}");
                if fields.contains(&key.as_str()) && !HEX_FIELD_PATHS.contains(&at.as_str()) {
                    match field {
                        Value::String(text) => {
                            let WireU64(number) =
                                text.parse().map_err(|source| WireError::Text {
                                    path: at.clone(),
                                    source,
                                })?;
                            *field = Value::from(number);
                            continue;
                        }
                        Value::Number(number) => {
                            return Err(WireError::Number {
                                path: at,
                                number: number.to_string(),
                            });
                        }
                        Value::Null | Value::Bool(_) | Value::Array(_) | Value::Object(_) => {}
                    }
                }
                to_numbers_at(field, fields, &at)?;
            }
        }
        Value::Array(items) => {
            for (index, item) in items.iter_mut().enumerate() {
                to_numbers_at(item, fields, &format!("{path}[{index}]"))?;
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
    Ok(())
}

/// A u64 argument. A test file writes a number and the agent protocol writes
/// text, so both decode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct WireU64(pub u64);

/// The text form of the protocol: decimal digits without a sign, padding or
/// leading zeros.
impl FromStr for WireU64 {
    type Err = TextError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let canonical = !text.is_empty()
            && text.bytes().all(|byte| byte.is_ascii_digit())
            && (text == "0" || !text.starts_with('0'));
        if !canonical {
            return Err(TextError::NotDecimal(text.to_owned()));
        }
        text.parse()
            .map(Self)
            .map_err(|_| TextError::TooLarge(text.to_owned()))
    }
}

impl<'de> Deserialize<'de> for WireU64 {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct NumberOrText;

        impl Visitor<'_> for NumberOrText {
            type Value = WireU64;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a u64 as a number or as decimal text")
            }

            fn visit_u64<E: de::Error>(self, value: u64) -> Result<WireU64, E> {
                Ok(WireU64(value))
            }

            fn visit_i64<E: de::Error>(self, value: i64) -> Result<WireU64, E> {
                u64::try_from(value)
                    .map(WireU64)
                    .map_err(|_| E::custom(format!("{value} is negative")))
            }

            fn visit_str<E: de::Error>(self, text: &str) -> Result<WireU64, E> {
                text.parse().map_err(E::custom)
            }
        }

        deserializer.deserialize_any(NumberOrText)
    }
}

/// Serde for an optional u64 that always travels as decimal text, such as the
/// `operation_id` of an error.
pub mod optional_text {
    use super::WireU64;
    use serde::{Deserialize, Deserializer, Serializer};

    /// # Errors
    ///
    /// Fails when the serializer fails.
    #[expect(
        clippy::ref_option,
        reason = "`#[serde(with)]` passes a reference to the field, an `Option<u64>`"
    )]
    pub fn serialize<S: Serializer>(value: &Option<u64>, serializer: S) -> Result<S::Ok, S::Error> {
        match value {
            Some(value) => serializer.serialize_str(&value.to_string()),
            None => serializer.serialize_none(),
        }
    }

    /// # Errors
    ///
    /// Fails on a number, which the protocol never writes for a u64.
    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<u64>, D::Error> {
        Option::<String>::deserialize(deserializer)?
            .map(|text| {
                text.parse::<WireU64>()
                    .map(|WireU64(value)| value)
                    .map_err(serde::de::Error::custom)
            })
            .transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn given_numbers_when_writing_text_should_keep_user_maps() {
        let mut value = json!({
            "offset": 9_007_199_254_740_993_u64,
            "count": 2,
            "messages": [{"offset": 1, "headers": {"offset": {"kind": "uint64", "value": "3"}}}],
            "options": {"timestamp": {"value": "4", "kind": "uint64", "explicit": true}},
        });
        to_text(&mut value, &RESULT_FIELDS);
        assert_eq!(
            value,
            json!({
                "offset": "9007199254740993",
                "count": 2,
                "messages": [{"offset": "1", "headers": {"offset": {"kind": "uint64", "value": "3"}}}],
                "options": {"timestamp": {"value": "4", "kind": "uint64", "explicit": true}},
            })
        );
        to_numbers(&mut value, &RESULT_FIELDS).unwrap();
        assert_eq!(value["offset"], json!(9_007_199_254_740_993_u64));
        assert_eq!(value["messages"][0]["offset"], json!(1));
    }

    #[test]
    fn given_a_number_at_a_u64_field_when_reading_should_fail() {
        let mut value = json!({"messages": [{"offset": 1}]});
        let error = to_numbers(&mut value, &RESULT_FIELDS).unwrap_err();
        assert!(error.to_string().contains(".messages[0].offset"), "{error}");
    }

    #[test]
    fn given_text_that_is_not_a_canonical_u64_when_parsing_should_fail() {
        for text in ["", "-1", "+1", "01", "1.0", "18446744073709551616", " 1"] {
            assert!(text.parse::<WireU64>().is_err(), "{text}");
        }
        assert_eq!("0".parse(), Ok(WireU64(0)));
        assert_eq!("18446744073709551615".parse(), Ok(WireU64(u64::MAX)));
    }

    #[test]
    fn given_a_number_or_text_when_decoding_an_argument_should_accept_both() {
        assert_eq!(
            serde_json::from_value::<WireU64>(json!(7)).unwrap(),
            WireU64(7)
        );
        assert_eq!(
            serde_json::from_value::<WireU64>(json!("9007199254740993")).unwrap(),
            WireU64(9_007_199_254_740_993)
        );
        assert!(serde_json::from_value::<WireU64>(json!(-1)).is_err());
        assert!(serde_json::from_value::<WireU64>(json!("007")).is_err());
    }

    #[test]
    fn given_cluster_scaling_incarnation_paths_when_converting_should_distinguish_u64_from_hex() {
        let mut value = json!({
            "placement": {
                "stop": {
                    "kind": "removed",
                    "node_id": 2,
                    "incarnation": "fedcba98765432100123456789abcdef",
                    "decided_op": 9_223_372_036_854_775_813_u64,
                }
            },
            "activation": {
                "blocker": {
                    "incarnation": 9_007_199_254_740_993_u64,
                    "namespace": 42_u64,
                    "configuration_epoch": 3_u64,
                }
            }
        });
        to_text(&mut value, &CLUSTER_SCALING_FIELDS);
        assert_eq!(
            value["placement"]["stop"]["incarnation"],
            json!("fedcba98765432100123456789abcdef")
        );
        assert_eq!(
            value["placement"]["stop"]["decided_op"],
            json!("9223372036854775813")
        );
        assert_eq!(
            value["activation"]["blocker"]["incarnation"],
            json!("9007199254740993")
        );
        to_numbers(&mut value, &CLUSTER_SCALING_FIELDS).unwrap();
        assert_eq!(
            value["placement"]["stop"]["incarnation"],
            json!("fedcba98765432100123456789abcdef")
        );
        assert_eq!(
            value["placement"]["stop"]["decided_op"],
            json!(9_223_372_036_854_775_813_u64)
        );
        assert_eq!(
            value["activation"]["blocker"]["incarnation"],
            json!(9_007_199_254_740_993_u64)
        );
    }
}
