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

use ::configs::ConfigurationError;
use iggy::prelude::IggyError;
use rmcp::{
    handler::server::tool::IntoCallToolResult,
    model::{CallToolResponse, CallToolResult, ErrorData},
};
use serde::Serialize;
use std::net::SocketAddr;
use thiserror::Error;
use tracing::{error, info, warn};

#[derive(Debug, Error)]
pub enum McpRuntimeError {
    #[error("Failed to create async runtime: {0}")]
    RuntimeCreation(#[source] std::io::Error),
    #[error("Failed to register shutdown signal: {0}")]
    SignalRegistration(#[source] std::io::Error),
    #[error("Failed to load configuration: {0}")]
    Configuration(#[source] ConfigurationError),
    #[error("Failed to initialize telemetry log exporter: {0}")]
    LogExporter(#[source] opentelemetry_otlp::ExporterBuildError),
    #[error("Failed to initialize telemetry trace exporter: {0}")]
    TraceExporter(#[source] opentelemetry_otlp::ExporterBuildError),
    #[error("Failed to create service")]
    FailedToCreateService,
    #[error("Failed to start HTTP server")]
    FailedToStartHttpServer,
    #[error("Invalid HTTP address: {0}")]
    InvalidHttpAddress(String),
    #[error(
        "HTTP address {0} accepts connections from other hosts, set http.auth_token or bind a loopback address"
    )]
    MissingHttpAuthToken(SocketAddr),
    #[error("CORS allows every origin, set http.auth_token or list the allowed origins")]
    UnrestrictedCorsWithoutAuthToken,
    #[error("http.allowed_hosts cannot be empty")]
    EmptyAllowedHosts,
    #[error("Invalid CORS configuration: {0}")]
    InvalidCorsConfiguration(String),
    #[error("Failed to load the HTTP TLS certificate or key: {0}")]
    HttpTls(#[source] std::io::Error),
    #[error("Iggy client error")]
    IggyClient(#[from] iggy::prelude::ClientError),
    #[error("Iggy error")]
    IggyError(#[from] iggy::prelude::IggyError),
    #[error("Missing Iggy credentials")]
    MissingIggyCredentials,
    #[error("Missing TLS certificate file")]
    MissingTlsCertificateFile,
    #[error("Failed to create Iggy consumer ID")]
    FailedToCreateConsumerId,
    #[error("Invalid API path")]
    InvalidApiPath,
    #[error("Token file not found: {0}")]
    TokenFileNotFound(String),
    #[error("Failed to read token file '{0}': {1}")]
    TokenFileReadError(String, String),
    #[error("Token file is empty: {0}")]
    TokenFileEmpty(String),
    #[error("Failed to list config environment variables")]
    ListConfigEnvVars(#[source] std::io::Error),
}

// A message can echo an argument of up to 16 MiB, and the result carries it twice, so
// an unbounded one can push the reply over the 16 MiB line limit that an rmcp stdio
// client applies to each line it reads.
const MAX_MESSAGE_BYTES: usize = 4096;

/// Why a tool call failed.
#[derive(Debug)]
pub enum ToolError {
    /// Refused before anything was sent, or the Iggy call failed. Returned as a tool
    /// result with `isError: true`, so the agent can correct the call, settle the
    /// operation or retry.
    Failed(ToolFailure),
    /// A fault of this server, returned as a JSON-RPC error.
    Internal(ErrorData),
}

/// The structured content of a failed tool call.
#[derive(Debug, Serialize)]
pub struct ToolFailure {
    code: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<u32>,
    message: String,
    outcome: Outcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    operation_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    recovery: Option<String>,
}

/// Whether a failed call may have changed state, so an agent knows if it can retry.
#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
enum Outcome {
    /// This call was refused or failed before it applied anything. It says nothing about
    /// an earlier operation that `operation_id` names.
    Failed,
    /// Sent with an unknown outcome, so it may or may not have been applied.
    Uncertain,
    /// Not sent, because an earlier operation with an unknown outcome blocks it.
    Blocked,
}

impl ToolError {
    /// A call refused because an argument is invalid.
    pub fn invalid_argument(message: impl Into<String>) -> Self {
        Self::refused("invalid_argument", message.into())
    }

    /// A call refused because the `[permissions]` configuration does not allow it.
    pub fn permission_denied(message: impl Into<String>) -> Self {
        Self::refused("permission_denied", message.into())
    }

    fn refused(code: &'static str, message: String) -> Self {
        Self::Failed(ToolFailure {
            code,
            id: None,
            message: bounded(message),
            outcome: Outcome::Failed,
            operation_id: None,
            recovery: None,
        })
    }
}

impl From<IggyError> for ToolError {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "IggyError has hundreds of variants, and each one not named here is a plain failure"
    )]
    fn from(error: IggyError) -> Self {
        let (outcome, recovery) = match &error {
            IggyError::OperationUncertain(operation_id) => (
                Outcome::Uncertain,
                Some(format!(
                    "The write may or may not have been applied. Call resolve_operation with operation_id {operation_id} to settle it before retrying."
                )),
            ),
            IggyError::FetchProgressUncertain(operation_id) => (
                Outcome::Uncertain,
                Some(format!(
                    "The poll may or may not have stored the consumer offset. Call abandon_operation with operation_id {operation_id} before polling this partition again."
                )),
            ),
            IggyError::TransientNotCommitted | IggyError::RequestTooOld => (
                Outcome::Uncertain,
                Some(
                    "The call may or may not have been applied. Read the state it changes before retrying."
                        .to_owned(),
                ),
            ),
            IggyError::LaneBlocked(operation_id)
            | IggyError::PartitionLaneBlocked(_, operation_id) => (
                Outcome::Blocked,
                Some(format!(
                    "This call was not sent. Settle operation {operation_id} with resolve_operation or abandon_operation first."
                )),
            ),
            IggyError::OperationNotRetained(operation_id) => (
                Outcome::Failed,
                Some(format!(
                    "Operation {operation_id} is no longer retained, so its outcome is unknown unless an earlier resolve_operation call for it succeeded. Read the state it changes before retrying it."
                )),
            ),
            _ => (Outcome::Failed, None),
        };
        Self::Failed(ToolFailure {
            code: error.as_string(),
            id: Some(error.as_code()),
            message: bounded(error.to_string()),
            outcome,
            operation_id: error.operation_id().map(|id| id.to_string()),
            recovery,
        })
    }
}

impl IntoCallToolResult for ToolError {
    fn into_call_tool_result(self) -> Result<CallToolResponse, ErrorData> {
        let failure = match self {
            // The agent receives the failure and can act on it, so it is no fault of this server.
            Self::Failed(failure) => {
                let operation_id = failure.operation_id.as_deref();
                match failure.outcome {
                    Outcome::Failed => info!(
                        code = failure.code,
                        outcome = ?failure.outcome,
                        operation_id,
                        "{}",
                        failure.message
                    ),
                    // A write in doubt can need an operator, unlike a call that applied nothing.
                    Outcome::Uncertain | Outcome::Blocked => warn!(
                        code = failure.code,
                        outcome = ?failure.outcome,
                        operation_id,
                        "{}",
                        failure.message
                    ),
                }
                failure
            }
            Self::Internal(error) => {
                error!(data = ?error.data, "{}", error.message);
                return Err(error);
            }
        };
        // ToolFailure cannot fail to serialize today. If a later field can, the caller gets a
        // JSON-RPC error instead of a panic.
        let content = serde_json::to_value(&failure)
            .map_err(|error| ErrorData::internal_error(error.to_string(), None))?;
        CallToolResult::structured_error(content).into_call_tool_result()
    }
}

fn bounded(mut message: String) -> String {
    if message.len() > MAX_MESSAGE_BYTES {
        message.truncate(message.floor_char_boundary(MAX_MESSAGE_BYTES));
        message.push_str("...");
    }
    message
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    #[test]
    fn given_refused_call_when_reporting_should_return_failed_tool_result() {
        let reported = tool_result(ToolError::permission_denied(
            "Insufficient 'read' permissions",
        ));

        assert_eq!(reported.is_error, Some(true));
        let content = json!({
            "code": "permission_denied",
            "message": "Insufficient 'read' permissions",
            "outcome": "failed",
        });
        assert_eq!(reported.structured_content.as_ref(), Some(&content));
        let text = &reported.content[0].as_text().expect("a text copy").text;
        assert_eq!(serde_json::from_str::<Value>(text).expect("JSON"), content);
    }

    #[test]
    fn given_write_errors_when_reporting_should_say_whether_the_write_may_have_applied() {
        for (error, outcome, guidance) in [
            (
                IggyError::OperationUncertain(u64::MAX),
                "uncertain",
                Some("may or may not have been applied"),
            ),
            (
                IggyError::FetchProgressUncertain(u64::MAX),
                "uncertain",
                Some("abandon_operation"),
            ),
            (
                IggyError::TransientNotCommitted,
                "uncertain",
                Some("may or may not have been applied"),
            ),
            (
                IggyError::RequestTooOld,
                "uncertain",
                Some("may or may not have been applied"),
            ),
            (
                IggyError::LaneBlocked(u64::MAX),
                "blocked",
                Some("was not sent"),
            ),
            (
                IggyError::PartitionLaneBlocked(0, u64::MAX),
                "blocked",
                Some("was not sent"),
            ),
            (
                IggyError::OperationNotRetained(u64::MAX),
                "failed",
                Some("outcome is unknown"),
            ),
            (IggyError::InvalidCommand, "failed", None),
        ] {
            let code = error.as_string();
            let id = error.as_code();
            let operation_id = error.operation_id().map(|operation| operation.to_string());
            let content = structured_content(error);

            assert_eq!(content["code"], code, "{content}");
            assert_eq!(content["id"], id, "{content}");
            assert_eq!(
                content.get("operation_id").and_then(Value::as_str),
                operation_id.as_deref(),
                "{content}"
            );
            assert_eq!(content["outcome"], outcome, "{content}");
            match guidance {
                Some(guidance) => assert!(
                    content["recovery"]
                        .as_str()
                        .is_some_and(|recovery| recovery.contains(guidance)),
                    "{content} must say {guidance}"
                ),
                None => assert!(content.get("recovery").is_none(), "{content}"),
            }
        }
    }

    #[test]
    fn given_oversized_message_when_reporting_should_bound_it_at_a_char_boundary() {
        // A two-byte char at the limit proves that the cut keeps valid UTF-8.
        let argument = "é".repeat(MAX_MESSAGE_BYTES);

        let reported = tool_result(ToolError::invalid_argument(format!("x{argument}")));

        let content = reported.structured_content.expect("structured content");
        let message = content["message"].as_str().expect("message");
        assert!(
            message.len() <= MAX_MESSAGE_BYTES + "...".len(),
            "{}",
            message.len()
        );
        assert!(message.ends_with("..."));
        assert_eq!(content["code"], "invalid_argument");
    }

    #[test]
    fn given_server_fault_when_reporting_should_return_json_rpc_error() {
        let fault = ErrorData::internal_error("fail to serialize response to json", None);

        let reported = ToolError::Internal(fault.clone()).into_call_tool_result();

        assert!(matches!(reported, Err(error) if error == fault));
    }

    fn structured_content(error: IggyError) -> Value {
        let reported = tool_result(ToolError::from(error));
        assert_eq!(reported.is_error, Some(true));
        reported.structured_content.expect("structured content")
    }

    fn tool_result(error: ToolError) -> CallToolResult {
        match error.into_call_tool_result() {
            Ok(CallToolResponse::Complete(result)) => result,
            other => panic!("Expected a complete tool result, got {other:?}"),
        }
    }
}
