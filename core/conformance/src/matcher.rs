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

//! Compares an expectation from a test file with an actual JSON value.
//!
//! Every field of an expected object must match, and extra actual fields are
//! allowed. Lists match in order and in length. A one-key object whose key
//! starts with `$$` is an operator.

use serde_json::{Map, Number, Value};
use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt;
use std::io::{Cursor, Read};
use zip::ZipArchive;

const TYPE_NAMES: [&str; 7] = [
    "null", "boolean", "number", "integer", "string", "array", "object",
];

/// The captures that the run makes before each test. A test reads them and
/// never captures them.
pub const RUN_CAPTURES: [&str; 6] = [
    "root_username",
    "root_password",
    "server_address",
    "leader_address",
    "follower_address",
    "transport",
];

/// Values that `$$capture` stored for the rest of a test.
#[derive(Debug, Default, Clone)]
pub struct Captures(HashMap<String, Value>);

impl Captures {
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&Value> {
        self.0.get(name)
    }

    pub fn insert(&mut self, name: &str, value: Value) {
        let _previous = self.0.insert(name.to_owned(), value);
    }
}

/// Where and why an actual value differs from its expectation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mismatch {
    pub path: String,
    pub message: String,
}

impl fmt::Display for Mismatch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.path.is_empty() {
            formatter.write_str(&self.message)
        } else {
            write!(formatter, "{}: {}", self.path, self.message)
        }
    }
}

/// Why a match failed. Only a mismatch is an answer of the SDK. The other
/// errors are mistakes of the test file, which a `$$not` or an `$$any` must
/// not turn into a match.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MatchError {
    #[error("{0}")]
    Mismatch(Mismatch),
    #[error("nothing captured {0:?}")]
    Uncaptured(String),
    #[error("{name:?} holds {value}, not a number")]
    NotANumber { name: String, value: String },
}

/// A `$$ref` in call arguments that cannot be resolved.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RefError {
    #[error("nothing captured {0:?}")]
    Uncaptured(String),
    #[error("{0} is not allowed in arguments")]
    Operator(String),
}

/// A malformed expectation, found when a file loads.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ExpectationError {
    #[error("an operator object has exactly one key: {0}")]
    OperatorKeys(String),
    #[error("unknown operator {0}")]
    UnknownOperator(String),
    #[error("invalid operand for {operator}: {operand}")]
    Operand { operator: String, operand: String },
    #[error("unknown type {0:?}")]
    UnknownType(String),
    #[error("$$exists works only as the value of a field")]
    ExistsOutsideField,
    #[error("{0:?} is a capture of the run, which a test only reads")]
    RunCapture(String),
}

/// A capture or a reference of an expectation, in the order of a match.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NameUse<'a> {
    Capture(&'a str),
    Ref(&'a str),
}

/// Matches `actual` against `expected` and stores the values of `$$capture`.
/// Captures are kept only when the whole match succeeds.
///
/// # Errors
///
/// Returns the first difference found, or a reference to a capture that the
/// test never made.
pub fn matches(
    expected: &Value,
    actual: &Value,
    captures: &mut Captures,
) -> Result<(), MatchError> {
    let mut attempt = captures.clone();
    match_at(expected, actual, &mut attempt, "")?;
    *captures = attempt;
    Ok(())
}

/// The index of the first item of `actual` that does not match the item of
/// `expected` at the same place. As in [`matches()`], lists of different
/// lengths differ first in their length, at the length of the shorter list,
/// so an earlier item that differs never hides an extra or a missing one.
/// `None` when the lists match as a whole.
#[must_use]
pub fn first_mismatch(expected: &[Value], actual: &[Value], captures: &Captures) -> Option<usize> {
    if expected.len() != actual.len() {
        return Some(expected.len().min(actual.len()));
    }
    let mut attempt = captures.clone();
    expected
        .iter()
        .zip(actual)
        .position(|(item, actual_item)| match_at(item, actual_item, &mut attempt, "").is_err())
}

/// Replaces every `{$$ref: name}` in call arguments with its captured value.
///
/// # Errors
///
/// Fails for a name that nothing captured and for any other operator.
pub fn resolve_refs(arguments: &Value, captures: &Captures) -> Result<Value, RefError> {
    if let Some((operator, operand)) = operator(arguments) {
        return match (operator, operand) {
            ("$$ref", Value::String(name)) => captures
                .get(name)
                .cloned()
                .ok_or_else(|| RefError::Uncaptured(name.clone())),
            _ => Err(RefError::Operator(operator.to_owned())),
        };
    }
    match arguments {
        Value::Object(fields) => fields
            .iter()
            .map(|(key, value)| Ok((key.clone(), resolve_refs(value, captures)?)))
            .collect::<Result<_, RefError>>()
            .map(Value::Object),
        Value::Array(items) => items
            .iter()
            .map(|item| resolve_refs(item, captures))
            .collect::<Result<_, RefError>>()
            .map(Value::Array),
        other @ (Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_)) => {
            Ok(other.clone())
        }
    }
}

/// Checks that call arguments use no operator but `$$ref`, so that a mistake
/// fails the load instead of a run.
///
/// # Errors
///
/// Returns the first other operator.
pub fn validate_arguments(arguments: &Value) -> Result<(), RefError> {
    if let Some((operator, operand)) = operator(arguments) {
        return match (operator, operand) {
            ("$$ref", Value::String(_)) => Ok(()),
            _ => Err(RefError::Operator(operator.to_owned())),
        };
    }
    match arguments {
        Value::Object(fields) => fields.values().try_for_each(validate_arguments),
        Value::Array(items) => items.iter().try_for_each(validate_arguments),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => Ok(()),
    }
}

/// Checks that every operator in an expectation is known and well formed, so
/// that a mistake fails the load instead of a run.
///
/// # Errors
///
/// Returns the first invalid operator.
pub fn validate_expectation(expected: &Value) -> Result<(), ExpectationError> {
    validate_at(expected, false)
}

/// The captures and references of `expected` in the order in which a match
/// meets them. A capture under `$$not` never lasts, so it is left out.
#[must_use]
pub fn name_uses(expected: &Value) -> Vec<NameUse<'_>> {
    let mut uses = Vec::new();
    collect_names(expected, true, &mut uses);
    uses
}

fn collect_names<'a>(expected: &'a Value, lasting: bool, uses: &mut Vec<NameUse<'a>>) {
    if let Some((operator, operand)) = operator(expected) {
        match (operator, operand) {
            ("$$capture", Value::String(name)) => {
                if lasting {
                    uses.push(NameUse::Capture(name));
                }
            }
            ("$$ref", Value::String(name)) => uses.push(NameUse::Ref(name)),
            ("$$not", inner) => collect_names(inner, false, uses),
            (_, operand) => collect_names(operand, lasting, uses),
        }
        return;
    }
    match expected {
        Value::Object(fields) => fields
            .values()
            .for_each(|field| collect_names(field, lasting, uses)),
        Value::Array(items) => items
            .iter()
            .for_each(|item| collect_names(item, lasting, uses)),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
}

/// `in_field` is true for the value of an object field, the only place where
/// `$$exists` can tell an absent field from a present one.
fn validate_at(expected: &Value, in_field: bool) -> Result<(), ExpectationError> {
    if let Value::Object(fields) = expected
        && fields.len() > 1
        && fields.keys().any(|key| key.starts_with("$$"))
    {
        return Err(ExpectationError::OperatorKeys(compact(expected)));
    }
    if let Some((operator, operand)) = operator(expected) {
        return validate_operator(operator, operand, in_field);
    }
    match expected {
        Value::Object(fields) => fields
            .values()
            .try_for_each(|field| validate_at(field, true)),
        Value::Array(items) => items.iter().try_for_each(|item| validate_at(item, false)),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => Ok(()),
    }
}

fn validate_operator(
    operator: &str,
    operand: &Value,
    in_field: bool,
) -> Result<(), ExpectationError> {
    let invalid = || ExpectationError::Operand {
        operator: operator.to_owned(),
        operand: compact(operand),
    };
    match (operator, operand) {
        ("$$exists", Value::Bool(_)) if in_field => Ok(()),
        ("$$exists", Value::Bool(_)) => Err(ExpectationError::ExistsOutsideField),
        ("$$capture", Value::String(name)) if RUN_CAPTURES.contains(&name.as_str()) => {
            Err(ExpectationError::RunCapture(name.clone()))
        }
        ("$$capture" | "$$ref", Value::String(_)) | ("$$gte" | "$$lte", Value::Number(_)) => Ok(()),
        ("$$gte" | "$$lte", bound)
            if matches!(self::operator(bound), Some(("$$ref", Value::String(_)))) =>
        {
            Ok(())
        }
        ("$$type", Value::String(name)) => validate_type_name(name),
        ("$$type", Value::Array(names)) if !names.is_empty() => names.iter().try_for_each(|name| {
            name.as_str()
                .ok_or_else(invalid)
                .and_then(validate_type_name)
        }),
        ("$$any", Value::Array(items)) if !items.is_empty() => {
            items.iter().try_for_each(|item| validate_at(item, false))
        }
        ("$$unordered" | "$$contains", Value::Array(items)) => {
            items.iter().try_for_each(|item| validate_at(item, false))
        }
        ("$$not" | "$$len", inner) => validate_at(inner, false),
        ("$$zip", Value::Object(members)) => members
            .values()
            .try_for_each(|member| validate_at(member, true)),
        (
            "$$exists" | "$$capture" | "$$ref" | "$$gte" | "$$lte" | "$$type" | "$$any"
            | "$$unordered" | "$$contains" | "$$zip",
            _,
        ) => Err(invalid()),
        _ => Err(ExpectationError::UnknownOperator(operator.to_owned())),
    }
}

fn validate_type_name(name: &str) -> Result<(), ExpectationError> {
    if TYPE_NAMES.contains(&name) {
        Ok(())
    } else {
        Err(ExpectationError::UnknownType(name.to_owned()))
    }
}

fn match_at(
    expected: &Value,
    actual: &Value,
    captures: &mut Captures,
    path: &str,
) -> Result<(), MatchError> {
    if let Some((operator, operand)) = operator(expected) {
        return match_operator(operator, operand, actual, captures, path);
    }
    match expected {
        Value::Object(fields) => {
            let Value::Object(actual_fields) = actual else {
                return Err(mismatch(path, expected, actual));
            };
            for (key, field_expected) in fields {
                let field_path = join(path, key);
                let field_actual = actual_fields.get(key);
                if let Some(("$$exists", Value::Bool(wanted))) = operator(field_expected) {
                    let exists = field_actual.is_some_and(|value| !value.is_null());
                    if exists != *wanted {
                        let message = if *wanted {
                            "is missing".to_owned()
                        } else {
                            format!(
                                "must be absent, got {}",
                                compact(field_actual.unwrap_or(&Value::Null))
                            )
                        };
                        return Err(failure(&field_path, message));
                    }
                    continue;
                }
                let Some(field_actual) = field_actual else {
                    return Err(failure(
                        &field_path,
                        format!("is missing, expected {}", compact(field_expected)),
                    ));
                };
                match_at(field_expected, field_actual, captures, &field_path)?;
            }
            Ok(())
        }
        Value::Array(items) => {
            let Value::Array(actual_items) = actual else {
                return Err(mismatch(path, expected, actual));
            };
            if items.len() != actual_items.len() {
                return Err(failure(
                    path,
                    format!(
                        "expected {} items, got {}: {}",
                        items.len(),
                        actual_items.len(),
                        compact(actual)
                    ),
                ));
            }
            for (index, (item, actual_item)) in items.iter().zip(actual_items).enumerate() {
                match_at(item, actual_item, captures, &format!("{path}[{index}]"))?;
            }
            Ok(())
        }
        _ if values_equal(expected, actual) => Ok(()),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {
            Err(mismatch(path, expected, actual))
        }
    }
}

fn match_operator(
    operator: &str,
    operand: &Value,
    actual: &Value,
    captures: &mut Captures,
    path: &str,
) -> Result<(), MatchError> {
    let fail = |message: String| Err(failure(path, message));
    match (operator, operand) {
        ("$$type", names) => {
            let names: Vec<&str> = match names {
                Value::String(name) => vec![name.as_str()],
                Value::Array(names) => names.iter().filter_map(Value::as_str).collect(),
                Value::Null | Value::Bool(_) | Value::Number(_) | Value::Object(_) => Vec::new(),
            };
            if names.iter().any(|name| has_type(actual, name)) {
                Ok(())
            } else {
                fail(format!("expected type {names:?}, got {}", compact(actual)))
            }
        }
        ("$$any", Value::Array(alternatives)) => {
            for alternative in alternatives {
                let mut attempt = captures.clone();
                match match_at(alternative, actual, &mut attempt, path) {
                    Ok(()) => {
                        *captures = attempt;
                        return Ok(());
                    }
                    Err(MatchError::Mismatch(_)) => {}
                    Err(invalid) => return Err(invalid),
                }
            }
            fail(format!(
                "matches none of {}, got {}",
                compact(operand),
                compact(actual)
            ))
        }
        ("$$not", inner) => {
            let mut attempt = captures.clone();
            match match_at(inner, actual, &mut attempt, path) {
                Ok(()) => fail(format!("must not match {}", compact(inner))),
                Err(MatchError::Mismatch(_)) => Ok(()),
                Err(invalid) => Err(invalid),
            }
        }
        ("$$len", inner) => {
            let length = match actual {
                Value::Array(items) => items.len(),
                Value::Object(fields) => fields.len(),
                Value::String(text) => text.chars().count(),
                Value::Null | Value::Bool(_) | Value::Number(_) => {
                    return fail(format!("$$len needs a list, got {}", compact(actual)));
                }
            };
            match_at(
                inner,
                &Value::from(length),
                captures,
                &format!("{path}.$$len"),
            )
        }
        ("$$gte" | "$$lte", bound) => match_bound(operator, bound, actual, captures, path),
        ("$$zip", members @ Value::Object(_)) => match zip_members(actual) {
            Ok(archive) => match_at(members, &archive, captures, &format!("{path}.$$zip")),
            Err(message) => fail(message),
        },
        ("$$unordered" | "$$contains", Value::Array(items)) => {
            match_items(operator, operand, items, actual, captures, path)
        }
        // A null capture would pass any later `$$ref` to a field that is
        // also absent, so a capture needs a value.
        ("$$capture", Value::String(name)) if actual.is_null() => {
            fail(format!("$$capture {name:?} needs a value, got null"))
        }
        ("$$capture", Value::String(name)) => {
            captures.insert(name, actual.clone());
            Ok(())
        }
        ("$$ref", Value::String(name)) => match captures.get(name) {
            Some(stored) if values_equal(stored, actual) => Ok(()),
            Some(stored) => fail(format!(
                "expected the value of {name:?}, {}, got {}",
                compact(stored),
                compact(actual)
            )),
            None => Err(MatchError::Uncaptured(name.clone())),
        },
        _ => fail(format!("invalid operator {operator}")),
    }
}

/// The members of the ZIP archive in the hex text `actual`, as an object of
/// each member name and the text of the member.
fn zip_members(actual: &Value) -> Result<Value, String> {
    let Value::String(text) = actual else {
        return Err(format!("$$zip needs hex text, got {}", compact(actual)));
    };
    let bytes = hex::decode(text).map_err(|error| format!("$$zip needs hex text: {error}"))?;
    let mut archive = ZipArchive::new(Cursor::new(bytes))
        .map_err(|error| format!("not a ZIP archive: {error}"))?;
    let mut members = Map::new();
    for index in 0..archive.len() {
        let failed = |error: &dyn fmt::Display| format!("member {index} of the archive: {error}");
        let mut member = archive.by_index(index).map_err(|error| failed(&error))?;
        let name = member.name().map_err(|error| failed(&error))?.into_owned();
        let mut content = Vec::new();
        let _length = member
            .read_to_end(&mut content)
            .map_err(|error| failed(&error))?;
        let content = String::from_utf8_lossy(&content).into_owned();
        let _previous = members.insert(name, Value::String(content));
    }
    Ok(Value::Object(members))
}

/// `$$gte` and `$$lte`: the bound is a number, or a `$$ref` to a captured
/// number.
fn match_bound(
    operator: &str,
    bound: &Value,
    actual: &Value,
    captures: &Captures,
    path: &str,
) -> Result<(), MatchError> {
    let fail = |message: String| Err(failure(path, message));
    let bound = match self::operator(bound) {
        Some(("$$ref", Value::String(name))) => match captures.get(name) {
            Some(Value::Number(stored)) => stored.clone(),
            Some(other) => {
                return Err(MatchError::NotANumber {
                    name: name.clone(),
                    value: compact(other),
                });
            }
            None => return Err(MatchError::Uncaptured(name.clone())),
        },
        _ => match bound {
            Value::Number(number) => number.clone(),
            other @ (Value::Null
            | Value::Bool(_)
            | Value::String(_)
            | Value::Array(_)
            | Value::Object(_)) => {
                return fail(format!("invalid bound {}", compact(other)));
            }
        },
    };
    let Value::Number(number) = actual else {
        return fail(format!(
            "{operator} needs a number, got {}",
            compact(actual)
        ));
    };
    let ordering = compare_numbers(number, &bound);
    let holds = if operator == "$$gte" {
        ordering != Ordering::Less
    } else {
        ordering != Ordering::Greater
    };
    if holds {
        Ok(())
    } else {
        fail(format!("{number} is not {operator} {bound}"))
    }
}

/// `$$unordered` and `$$contains`: each of `items` matches its own item of
/// the actual list, in any order.
fn match_items(
    operator: &str,
    operand: &Value,
    items: &[Value],
    actual: &Value,
    captures: &mut Captures,
    path: &str,
) -> Result<(), MatchError> {
    let fail = |message: String| Err(failure(path, message));
    let Value::Array(actual_items) = actual else {
        return fail(format!("{operator} needs a list, got {}", compact(actual)));
    };
    let exact = operator == "$$unordered";
    if exact && items.len() != actual_items.len() {
        return fail(format!(
            "expected {} items in any order, got {}: {}",
            items.len(),
            actual_items.len(),
            compact(actual)
        ));
    }
    let mut used = vec![false; actual_items.len()];
    if assign(items, actual_items, &mut used, captures, path)? {
        Ok(())
    } else {
        fail(format!(
            "no assignment of {} to {}",
            compact(operand),
            compact(actual)
        ))
    }
}

/// Assigns each expected item to a distinct actual item, with backtracking.
fn assign(
    items: &[Value],
    actual_items: &[Value],
    used: &mut [bool],
    captures: &mut Captures,
    path: &str,
) -> Result<bool, MatchError> {
    let Some((item, rest)) = items.split_first() else {
        return Ok(true);
    };
    for index in 0..actual_items.len() {
        if used[index] {
            continue;
        }
        let mut attempt = captures.clone();
        match match_at(item, &actual_items[index], &mut attempt, path) {
            Ok(()) => {}
            Err(MatchError::Mismatch(_)) => continue,
            Err(invalid) => return Err(invalid),
        }
        used[index] = true;
        if assign(rest, actual_items, used, &mut attempt, path)? {
            *captures = attempt;
            return Ok(true);
        }
        used[index] = false;
    }
    Ok(false)
}

/// The operator of a one-key `$$` object.
pub fn operator(value: &Value) -> Option<(&str, &Value)> {
    let Value::Object(fields) = value else {
        return None;
    };
    if fields.len() != 1 {
        return None;
    }
    fields
        .iter()
        .next()
        .filter(|(key, _)| key.starts_with("$$"))
        .map(|(key, operand)| (key.as_str(), operand))
}

/// Equality that treats `1` and `1.0` as one number.
#[must_use]
pub fn values_equal(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Number(left), Value::Number(right)) => {
            compare_numbers(left, right) == Ordering::Equal
        }
        (Value::Array(left), Value::Array(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right)
                    .all(|(left, right)| values_equal(left, right))
        }
        (Value::Object(left), Value::Object(right)) => {
            left.len() == right.len()
                && left.iter().all(|(key, value)| {
                    right
                        .get(key)
                        .is_some_and(|other| values_equal(value, other))
                })
        }
        _ => left == right,
    }
}

fn compare_numbers(left: &Number, right: &Number) -> Ordering {
    if let (Some(left), Some(right)) = (integer(left), integer(right)) {
        left.cmp(&right)
    } else {
        let left = left.as_f64().unwrap_or(f64::NAN);
        let right = right.as_f64().unwrap_or(f64::NAN);
        left.partial_cmp(&right).unwrap_or(Ordering::Less)
    }
}

fn integer(number: &Number) -> Option<i128> {
    number
        .as_u64()
        .map(i128::from)
        .or_else(|| number.as_i64().map(i128::from))
}

fn has_type(value: &Value, name: &str) -> bool {
    match name {
        "null" => value.is_null(),
        "boolean" => value.is_boolean(),
        "number" => value.is_number(),
        "integer" => value.as_number().and_then(integer).is_some(),
        "string" => value.is_string(),
        "array" => value.is_array(),
        "object" => value.is_object(),
        _ => false,
    }
}

fn join(path: &str, key: &str) -> String {
    if path.is_empty() {
        key.to_owned()
    } else {
        format!("{path}.{key}")
    }
}

fn failure(path: &str, message: String) -> MatchError {
    MatchError::Mismatch(Mismatch {
        path: path.to_owned(),
        message,
    })
}

fn mismatch(path: &str, expected: &Value, actual: &Value) -> MatchError {
    failure(
        path,
        format!("expected {}, got {}", compact(expected), compact(actual)),
    )
}

/// JSON text short enough for a failure message.
#[must_use]
pub fn compact(value: &Value) -> String {
    const LIMIT: usize = 300;
    let text = value.to_string();
    if text.len() <= LIMIT {
        return text;
    }
    let mut end = LIMIT;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &text[..end])
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn check(expected: &Value, actual: &Value) -> Result<Captures, MatchError> {
        let mut captures = Captures::default();
        matches(expected, actual, &mut captures).map(|()| captures)
    }

    fn mismatched(result: &Result<Captures, MatchError>) -> bool {
        matches!(result, Err(MatchError::Mismatch(_)))
    }

    #[test]
    fn given_extra_actual_fields_when_matching_should_pass() {
        assert!(check(&json!({"name": "a"}), &json!({"name": "a", "id": 1})).is_ok());
    }

    #[test]
    fn given_a_missing_field_when_matching_should_name_its_path() {
        let error = check(&json!({"topic": {"name": "a"}}), &json!({"topic": {}})).unwrap_err();
        let MatchError::Mismatch(mismatch) = error else {
            panic!("{error:?}");
        };
        assert_eq!(mismatch.path, "topic.name");
    }

    #[test]
    fn given_lists_of_other_lengths_when_matching_should_fail() {
        assert!(mismatched(&check(&json!([1, 2]), &json!([1, 2, 3]))));
    }

    /// The hex text of a stored ZIP archive with `members`.
    fn zip_hex(members: &[(&str, &str)]) -> Value {
        let mut writer = zip::ZipWriter::new(Cursor::new(Vec::new()));
        let options = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Stored);
        for (name, content) in members {
            writer.start_file(*name, options).unwrap();
            std::io::Write::write_all(&mut writer, content.as_bytes()).unwrap();
        }
        Value::from(hex::encode(writer.finish().unwrap().into_inner()))
    }

    #[test]
    fn given_a_zip_archive_when_matching_its_members_should_compare_their_text() {
        let expected = json!({"$$zip": {"test.txt": "test\n"}});
        assert!(check(&expected, &zip_hex(&[("test.txt", "test\n")])).is_ok());
        assert!(mismatched(&check(
            &expected,
            &zip_hex(&[("test.txt", "other\n")])
        )));
        assert!(mismatched(&check(&expected, &zip_hex(&[]))));
        assert!(mismatched(&check(&expected, &json!("not hex"))));
        assert!(mismatched(&check(&expected, &json!("504b0304"))));
    }

    #[test]
    fn given_a_zip_operator_without_members_when_validating_should_refuse_it() {
        let members = json!({"payload_hex": {"$$zip": {"test.txt": {"$$type": "string"}}}});
        assert!(validate_expectation(&members).is_ok());
        assert!(validate_expectation(&json!({"payload_hex": {"$$zip": "test.txt"}})).is_err());
    }

    #[test]
    fn given_integer_and_float_forms_when_matching_should_compare_numbers() {
        assert!(check(&json!(10), &json!(10.0)).is_ok());
    }

    #[test]
    fn given_exists_false_when_the_field_is_present_should_fail() {
        assert!(mismatched(&check(
            &json!({"key": {"$$exists": false}}),
            &json!({"key": "x"})
        )));
        assert!(check(&json!({"key": {"$$exists": false}}), &json!({})).is_ok());
    }

    #[test]
    fn given_a_capture_when_a_later_ref_differs_should_fail() {
        let mut captures = check(&json!({"op": {"$$capture": "lost"}}), &json!({"op": 7})).unwrap();
        assert!(matches(&json!({"$$ref": "lost"}), &json!(7), &mut captures).is_ok());
        assert!(matches(&json!({"$$ref": "lost"}), &json!(8), &mut captures).is_err());
    }

    #[test]
    fn given_a_null_when_capturing_should_fail() {
        assert!(mismatched(&check(
            &json!({"op": {"$$capture": "lost"}}),
            &json!({"op": null})
        )));
    }

    #[test]
    fn given_a_failed_match_when_it_captured_should_keep_no_capture() {
        let mut captures = Captures::default();
        let result = matches(
            &json!({"op": {"$$capture": "lost"}, "name": "x"}),
            &json!({"op": 7, "name": "y"}),
            &mut captures,
        );
        assert!(result.is_err());
        assert!(captures.get("lost").is_none());
    }

    #[test]
    fn given_unordered_items_when_matching_should_assign_each_once() {
        assert!(check(&json!({"$$unordered": [1, 2]}), &json!([2, 1])).is_ok());
        assert!(mismatched(&check(
            &json!({"$$unordered": [1, 1]}),
            &json!([1, 2])
        )));
    }

    #[test]
    fn given_contains_when_the_list_has_more_items_should_pass() {
        assert!(
            check(
                &json!({"$$contains": [{"name": "b"}]}),
                &json!([{"name": "a"}, {"name": "b"}])
            )
            .is_ok()
        );
        assert!(mismatched(&check(
            &json!({"$$contains": [{"name": "c"}]}),
            &json!([{"name": "a"}])
        )));
    }

    #[test]
    fn given_a_captured_bound_when_matching_should_compare_with_it() {
        let mut captures = Captures::default();
        captures.insert("own_op", json!(10));
        let below = json!({"$$lte": {"$$ref": "own_op"}});
        assert!(matches(&below, &json!(9), &mut captures).is_ok());
        assert!(matches(&below, &json!(11), &mut captures).is_err());
        assert!(validate_expectation(&below).is_ok());
    }

    #[test]
    fn given_bounds_and_lengths_when_matching_should_compare() {
        assert!(check(&json!({"$$gte": 1}), &json!(3)).is_ok());
        assert!(mismatched(&check(&json!({"$$lte": 1}), &json!(3))));
        assert!(check(&json!({"$$len": 2}), &json!(["a", "b"])).is_ok());
        assert!(mismatched(&check(
            &json!({"$$len": {"$$gte": 1}}),
            &json!([])
        )));
    }

    #[test]
    fn given_any_and_not_when_matching_should_combine() {
        assert!(check(&json!({"$$any": [1, "x"]}), &json!("x")).is_ok());
        assert!(mismatched(&check(&json!({"$$not": 1}), &json!(1))));
        assert!(check(&json!({"$$not": 2}), &json!(1)).is_ok());
    }

    #[test]
    fn given_an_integer_below_a_captured_bound_when_the_value_is_malformed_should_fail() {
        let mut captures = Captures::default();
        captures.insert("deleted_op", json!(10));
        let below = json!({"$$not": {"$$any": [
            {"$$not": {"$$type": "integer"}},
            {"$$gte": {"$$ref": "deleted_op"}},
        ]}});
        assert!(validate_expectation(&below).is_ok());
        assert!(matches(&below, &json!(9), &mut captures).is_ok());
        for actual in [
            json!(10),
            json!(11),
            json!(9.5),
            json!(null),
            json!(false),
            json!("invalid"),
        ] {
            let result = matches(&below, &actual, &mut captures);
            assert!(matches!(result, Err(MatchError::Mismatch(_))), "{actual}");
        }
    }

    #[test]
    fn given_an_uncaptured_ref_under_not_or_any_when_matching_should_be_an_error_of_the_test() {
        for expected in [
            json!({"$$not": {"$$ref": "typo"}}),
            json!({"$$any": [{"$$ref": "typo"}, 1]}),
            json!({"$$contains": [{"$$ref": "typo"}]}),
            json!({"$$lte": {"$$ref": "typo"}}),
        ] {
            assert_eq!(
                check(&expected, &json!([1])).unwrap_err(),
                MatchError::Uncaptured("typo".to_owned()),
                "{expected}"
            );
        }
    }

    #[test]
    fn given_lists_when_finding_the_first_mismatch_should_name_its_index() {
        let captures = Captures::default();
        let expected = [json!({"a": 1}), json!({"a": 2})];
        assert_eq!(
            first_mismatch(&expected, &[json!({"a": 1}), json!({"a": 3})], &captures),
            Some(1)
        );
        assert_eq!(
            first_mismatch(&expected, &[json!({"a": 1})], &captures),
            Some(1)
        );
        assert_eq!(
            first_mismatch(
                &expected,
                &[json!({"a": 1}), json!({"a": 2}), json!({"a": 4})],
                &captures
            ),
            Some(2)
        );
        assert_eq!(
            first_mismatch(&expected, &[json!({"a": 1}), json!({"a": 2})], &captures),
            None
        );
    }

    #[test]
    fn given_lists_of_different_lengths_when_an_earlier_item_differs_should_name_the_length() {
        let captures = Captures::default();
        let expected = [json!({"a": 1}), json!({"a": 2})];
        assert_eq!(
            first_mismatch(
                &expected,
                &[json!({"a": 9}), json!({"a": 2}), json!({"a": 4})],
                &captures
            ),
            Some(2)
        );
        assert_eq!(
            first_mismatch(&expected, &[json!({"a": 9})], &captures),
            Some(1)
        );
    }

    #[test]
    fn given_refs_in_arguments_when_resolving_should_substitute() {
        let mut captures = Captures::default();
        captures.insert("lost", json!(5));
        let resolved =
            resolve_refs(&json!({"operation_id": {"$$ref": "lost"}}), &captures).unwrap();
        assert_eq!(resolved, json!({"operation_id": 5}));
        assert_eq!(
            resolve_refs(&json!({"$$gte": 1}), &captures),
            Err(RefError::Operator("$$gte".to_owned()))
        );
        assert!(validate_arguments(&json!({"a": [{"$$ref": "x"}]})).is_ok());
        assert!(validate_arguments(&json!({"a": {"$$capture": "x"}})).is_err());
    }

    #[test]
    fn given_malformed_operators_when_validating_should_fail() {
        assert!(validate_expectation(&json!({"$$type": "text"})).is_err());
        assert!(validate_expectation(&json!({"$$gte": 1, "x": 2})).is_err());
        assert!(validate_expectation(&json!({"$$what": 1})).is_err());
        assert!(validate_expectation(&json!({"a": [{"$$capture": "x"}]})).is_ok());
    }

    #[test]
    fn given_exists_outside_a_field_or_a_run_capture_when_validating_should_fail() {
        assert!(validate_expectation(&json!({"key": {"$$exists": false}})).is_ok());
        for expected in [
            json!({"$$exists": true}),
            json!([{"$$exists": true}]),
            json!({"key": {"$$not": {"$$exists": true}}}),
        ] {
            assert_eq!(
                validate_expectation(&expected),
                Err(ExpectationError::ExistsOutsideField),
                "{expected}"
            );
        }
        assert_eq!(
            validate_expectation(&json!({"address": {"$$capture": "leader_address"}})),
            Err(ExpectationError::RunCapture("leader_address".to_owned()))
        );
    }

    #[test]
    fn given_an_expectation_when_listing_names_should_follow_the_match_and_skip_not() {
        let expected = json!([
            {"request": {"$$capture": "lost"}},
            {"request": {"$$not": {"$$ref": "lost"}}, "op": {"$$not": {"$$capture": "gone"}}},
            {"size": {"$$lte": {"$$ref": "bound"}}},
        ]);
        assert_eq!(
            name_uses(&expected),
            [
                NameUse::Capture("lost"),
                NameUse::Ref("lost"),
                NameUse::Ref("bound"),
            ]
        );
    }
}
