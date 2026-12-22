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

//! The JSON-lines protocol between the orchestrator and an SDK agent.
//!
//! The agent writes a `hello` line first. Then the orchestrator writes one
//! request per line and the agent answers each with a line that carries the
//! same `id`. The agent writes its logs to stderr only.

use crate::format::{Credentials, Transport};
use crate::iggy_errors;
use crate::matcher::compact;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use std::fmt;

/// The protocol version, which also versions the canonical result forms.
pub const PROTOCOL_VERSION: u32 = 1;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HelloLine {
    pub hello: Hello,
}

/// The first line that an agent writes: what it runs and what it supports.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Hello {
    /// The SDK name, such as `rust`, which names the run in the reports.
    pub sdk: String,
    /// The version of the SDK that the agent runs.
    pub sdk_version: String,
    /// The protocol version of the agent, which must be `PROTOCOL_VERSION`.
    pub protocol: u32,
    /// The transports for which the agent can create clients.
    pub transports: Vec<Transport>,
    /// What the agent implements beyond the methods that every agent has.
    pub capabilities: Vec<String>,
}

/// A request. Its `id` is a JSON number, unlike the u64 values of arguments
/// and results: a run never counts near 2^53 requests.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestLine {
    pub id: u64,
    #[serde(flatten)]
    pub request: Request,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Request {
    /// Creates an entity. Only clients are created this way.
    Create {
        kind: EntityKind,
        entity: String,
        args: Value,
    },
    /// Calls a method of an entity and answers with its result.
    Call {
        entity: String,
        method: String,
        args: Value,
        /// Keeps the entity that the call creates under this id.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        save_as: Option<String>,
    },
    /// Starts a call as a task and answers at once.
    Start {
        task: String,
        entity: String,
        method: String,
        args: Value,
    },
    /// Answers with the result of a task once it ends, and the time it ran.
    Await { task: String },
    /// Cancels a task, as an application drops a call it no longer wants.
    Cancel { task: String },
    /// Closes an entity.
    Close { entity: String },
    /// Closes every entity and cancels every task.
    Reset,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntityKind {
    Client,
    Reader,
    Consumer,
}

/// The arguments of `create` for a client.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateClientArgs {
    pub transport: Transport,
    pub address: String,
    /// Signs in after the connect. `None` leaves the client signed out.
    pub login: Option<Credentials>,
    /// The rack of the client, for a rack-aware reader or balanced send.
    /// `None` leaves the client without a rack.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rack: Option<String>,
}

/// One answer line: exactly one of the four answer fields.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResponseLine {
    pub id: u64,
    /// The milliseconds from the start of a task to its end, in the answer to
    /// `await`. Time bounds of an `await` count it, so operations between the
    /// start and the await do not move them. A JSON number, as `id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elapsed_ms: Option<u64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<AgentError>,
    /// The SDK has no such method, argument or entity kind.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unsupported: Option<String>,
    /// The agent itself failed, for example on an argument it cannot read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<String>,
}

/// An error that the SDK returned.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentError {
    pub code: u32,
    /// The retained operation of the errors 14006 to 14010, as decimal text.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::wire::optional_text"
    )]
    pub operation_id: Option<u64>,
    /// The partition of `partition_lane_blocked`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition_id: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

impl fmt::Display for AgentError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = iggy_errors::name_of(self.code).unwrap_or("unknown");
        write!(formatter, "{} ({name})", self.code)?;
        if let Some(operation_id) = self.operation_id {
            write!(formatter, " of operation {operation_id}")?;
        }
        if let Some(partition_id) = self.partition_id {
            write!(formatter, " on partition {partition_id}")?;
        }
        if let Some(message) = &self.message {
            write!(formatter, ": {message}")?;
        }
        Ok(())
    }
}

/// An answer, decoded from a [`ResponseLine`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    Result(Value),
    Error(AgentError),
    Unsupported(String),
    Failure(String),
}

impl fmt::Display for Reply {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Result(value) => write!(formatter, "the result {}", compact(value)),
            Self::Error(error) => write!(formatter, "the error {error}"),
            Self::Unsupported(reason) => write!(formatter, "unsupported: {reason}"),
            Self::Failure(reason) => write!(formatter, "agent failure: {reason}"),
        }
    }
}

/// A reply with the time that its task ran, which only an `await` has.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Answer {
    pub reply: Reply,
    pub elapsed_ms: Option<u64>,
}

impl From<Reply> for Answer {
    fn from(reply: Reply) -> Self {
        Self {
            reply,
            elapsed_ms: None,
        }
    }
}

impl Answer {
    #[must_use]
    pub fn into_line(self, id: u64) -> ResponseLine {
        let mut line = ResponseLine {
            id,
            elapsed_ms: self.elapsed_ms,
            result: None,
            error: None,
            unsupported: None,
            failure: None,
        };
        match self.reply {
            Reply::Result(value) => line.result = Some(value),
            Reply::Error(error) => line.error = Some(error),
            Reply::Unsupported(reason) => line.unsupported = Some(reason),
            Reply::Failure(reason) => line.failure = Some(reason),
        }
        line
    }
}

/// An answer line that breaks the protocol.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AnswerError {
    #[error("answer {0} must carry exactly one of result, error, unsupported and failure")]
    NotOneAnswer(u64),
}

impl TryFrom<ResponseLine> for Answer {
    type Error = AnswerError;

    fn try_from(line: ResponseLine) -> Result<Self, AnswerError> {
        let reply = match (line.result, line.error, line.unsupported, line.failure) {
            (Some(value), None, None, None) => Reply::Result(value),
            (None, Some(error), None, None) => Reply::Error(error),
            (None, None, Some(reason), None) => Reply::Unsupported(reason),
            (None, None, None, Some(reason)) => Reply::Failure(reason),
            _ => return Err(AnswerError::NotOneAnswer(line.id)),
        };
        Ok(Self {
            reply,
            elapsed_ms: line.elapsed_ms,
        })
    }
}

fn present<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn given_a_null_result_when_encoding_should_keep_the_result_key() {
        let line = Answer::from(Reply::Result(Value::Null)).into_line(3);
        let text = serde_json::to_string(&line).unwrap();
        assert_eq!(text, r#"{"id":3,"result":null}"#);
        let decoded: ResponseLine = serde_json::from_str(&text).unwrap();
        assert_eq!(
            Answer::try_from(decoded).unwrap(),
            Answer::from(Reply::Result(Value::Null))
        );
    }

    #[test]
    fn given_an_await_answer_when_decoding_should_keep_the_elapsed_time() {
        let line: ResponseLine =
            serde_json::from_value(json!({"id": 4, "elapsed_ms": 1002, "result": null})).unwrap();
        assert_eq!(Answer::try_from(line).unwrap().elapsed_ms, Some(1002));
    }

    #[test]
    fn given_two_answer_fields_when_decoding_should_fail() {
        let line: ResponseLine =
            serde_json::from_value(json!({"id": 1, "result": 1, "unsupported": "x"})).unwrap();
        assert_eq!(Answer::try_from(line), Err(AnswerError::NotOneAnswer(1)));
    }

    #[test]
    fn given_a_call_when_encoding_should_flatten_the_operation() {
        let line = RequestLine {
            id: 2,
            request: Request::Call {
                entity: "client0".to_owned(),
                method: "get_stream".to_owned(),
                args: json!({"stream_id": 1}),
                save_as: None,
            },
        };
        assert_eq!(
            serde_json::to_value(&line).unwrap(),
            json!({"id": 2, "op": "call", "entity": "client0", "method": "get_stream", "args": {"stream_id": 1}})
        );
    }
}
