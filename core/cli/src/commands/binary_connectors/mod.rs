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

/// HTTP client and endpoint settings for the connectors runtime API.
pub mod client;
/// Commands that manage the stored configuration versions of a connector.
pub mod config;
/// Command that shows one connector.
pub mod get_connector;
/// Command that lists connectors.
pub mod get_connectors;
/// Command that lists the transforms of a connector.
pub mod get_transforms;
/// Command that restarts a connector.
pub mod restart_connector;
/// Command that shows runtime statistics.
pub mod stats;

#[cfg(test)]
mod api_tests;

use serde_json::Value;

/// Reads one string field of a JSON object, empty when missing or not a string.
pub(crate) fn str_field<'a>(value: &'a Value, key: &str) -> &'a str {
    value.get(key).and_then(Value::as_str).unwrap_or_default()
}

/// Reads one boolean field of a JSON object, false when missing or not a bool.
pub(crate) fn bool_field(value: &Value, key: &str) -> bool {
    value.get(key).and_then(Value::as_bool).unwrap_or_default()
}

/// Reads a response body as a JSON array, failing on any other shape so a
/// changed or proxied reply is not shown as an empty list.
pub(crate) fn as_array<'a>(value: &'a Value, what: &str) -> anyhow::Result<&'a [Value]> {
    value
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| anyhow::anyhow!("connectors API returned {what} that is not a JSON array"))
}

/// Renders one JSON value for a table cell: strings bare, anything else compact.
pub(crate) fn cell(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Null => String::new(),
        Value::Bool(_) | Value::Number(_) | Value::Array(_) | Value::Object(_) => {
            serde_json::to_string(value).unwrap_or_default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn should_read_string_field() {
        let value = json!({ "key": "my-sink" });
        assert_eq!(str_field(&value, "key"), "my-sink");
        assert_eq!(str_field(&value, "missing"), "");
    }

    #[test]
    fn should_read_string_field_only_for_strings() {
        let value = json!({ "key": 42 });
        assert_eq!(str_field(&value, "key"), "");
    }

    #[test]
    fn should_read_bool_field() {
        let value = json!({ "enabled": true });
        assert!(bool_field(&value, "enabled"));
        assert!(!bool_field(&value, "missing"));
    }

    #[test]
    fn should_read_array_only_for_arrays() {
        assert_eq!(as_array(&json!([1, 2]), "x").unwrap().len(), 2);
        assert!(as_array(&json!({}), "x").is_err());
        assert!(as_array(&Value::Null, "x").is_err());
    }

    #[test]
    fn should_render_cells() {
        assert_eq!(cell(&json!("text")), "text");
        assert_eq!(cell(&Value::Null), "");
        assert_eq!(cell(&json!(3)), "3");
        assert_eq!(cell(&json!(true)), "true");
        assert_eq!(cell(&json!({ "a": 1 })), r#"{"a":1}"#);
    }
}
