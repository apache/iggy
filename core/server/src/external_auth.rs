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

//! External authentication callout.
//!
//! When enabled, the server POSTs credential and connection metadata to an
//! external HTTP service during login: a username and password, or a personal
//! access token, for each kind `credential_types` lists. The service decides
//! whether to map the caller to a pre-provisioned Iggy user (by username) or
//! deny the login.
//!
//! Per-thread in-flight callouts of each credential type are capped at
//! [`ExternalAuthConfig::max_concurrent_callouts`] via [`CalloutGuard`]. There is no per-client rate limit: operators should
//! rate-limit brute-force attempts at the network layer or inside the
//! external auth service itself.

use std::cell::{Cell, RefCell};
use std::fmt;
use std::marker::PhantomData;
use std::thread::LocalKey;
use std::time::{Duration, Instant};

use configs::external_auth::{ExternalAuthConfig, ExternalAuthCredentialType};
use futures::StreamExt;
use iggy_binary_protocol::requests::users::login_register::CredentialProof;
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::dispatch::login_error::LoginRegisterError;

const MAX_RESPONSE_BODY_BYTES: usize = 1_048_576;

/// Reject credentials longer than this before serializing them into the
/// callout body.
const MAX_CREDENTIAL_BYTES: usize = 8_192;

/// Shortest gap between two warnings about refused callouts of one kind.
/// Each shard thread keeps its own gap.
const REFUSAL_WARN_INTERVAL: Duration = Duration::from_secs(10);

thread_local! {
    // Lazily built per shard thread. `preflight` probes the build at boot
    // so a missing CA store fails startup, not the first login.
    static HTTP_CLIENT: RefCell<Option<cyper::Client>> = const { RefCell::new(None) };

    // Counted apart: a random token costs the sender no Argon2 wait, so a
    // flood of them must not take the slots of password logins.
    static IN_FLIGHT_PASSWORD_CALLOUTS: Cell<u32> = const { Cell::new(0) };
    static IN_FLIGHT_TOKEN_CALLOUTS: Cell<u32> = const { Cell::new(0) };

    // A client that is not signed in reaches these refusals with random
    // tokens, so an unthrottled warning lets it flood the log.
    static NOT_PRIMARY_WARN: Cell<WarnThrottle> = const { Cell::new(WarnThrottle::new()) };
    static ROLE_CHECK_DROPPED_WARN: Cell<WarnThrottle> = const { Cell::new(WarnThrottle::new()) };
    static OVERLOADED_WARN: Cell<WarnThrottle> = const { Cell::new(WarnThrottle::new()) };
}

/// Why a node answered a login retryable instead of calling out.
#[derive(Debug, Clone, Copy)]
pub enum CalloutRefusal {
    NotPrimary,
    RoleCheckDropped,
    Overloaded(u32),
}

impl CalloutRefusal {
    const fn throttle(self) -> &'static LocalKey<Cell<WarnThrottle>> {
        match self {
            Self::NotPrimary => &NOT_PRIMARY_WARN,
            Self::RoleCheckDropped => &ROLE_CHECK_DROPPED_WARN,
            Self::Overloaded(_) => &OVERLOADED_WARN,
        }
    }
}

impl fmt::Display for CalloutRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotPrimary => {
                f.write_str("node is not a metadata primary that applied its inherited log")
            }
            Self::RoleCheckDropped => f.write_str("shard 0 dropped the primary role check"),
            Self::Overloaded(in_flight) => write!(f, "{in_flight} callouts already in flight"),
        }
    }
}

/// Log a refused callout. The first refusal of each kind in an interval
/// gets a `warn!` with the count of refusals logged at `debug!` since the
/// previous warning. A retryable answer gives the client no reason, so this
/// line is the only place where an operator sees it.
pub fn log_callout_refusal(
    refusal: CalloutRefusal,
    credential_type: ExternalAuthCredentialType,
    transport_client_id: Option<u128>,
) {
    if let Some(suppressed) = warn_due(refusal.throttle()) {
        tracing::warn!(
            transport_client_id,
            credential_type = %credential_type,
            reason = %refusal,
            suppressed,
            "external auth callout refused"
        );
    } else {
        tracing::debug!(
            transport_client_id,
            credential_type = %credential_type,
            reason = %refusal,
            "external auth callout refused"
        );
    }
}

/// Whether a warning behind `throttle` is due on this thread, at most one per
/// [`REFUSAL_WARN_INTERVAL`]: `Some` holds how many were left out since the
/// last one. For warnings that a client can cause without credentials.
pub fn warn_due(throttle: &'static LocalKey<Cell<WarnThrottle>>) -> Option<u64> {
    let mut state = throttle.get();
    let due = state.due();
    throttle.set(state);
    due
}

/// Limits how often one kind of warning is logged, see [`warn_due`].
#[derive(Debug, Clone, Copy)]
pub struct WarnThrottle {
    last_warned_at: Option<Instant>,
    suppressed: u64,
}

impl WarnThrottle {
    pub const fn new() -> Self {
        Self {
            last_warned_at: None,
            suppressed: 0,
        }
    }

    /// [`warn_due`] for a throttle that the caller keeps itself.
    pub fn due(&mut self) -> Option<u64> {
        self.record(Instant::now(), REFUSAL_WARN_INTERVAL)
    }

    fn record(&mut self, now: Instant, interval: Duration) -> Option<u64> {
        if self
            .last_warned_at
            .is_some_and(|last| now.saturating_duration_since(last) < interval)
        {
            self.suppressed += 1;
            return None;
        }
        self.last_warned_at = Some(now);
        Some(std::mem::take(&mut self.suppressed))
    }
}

/// One in-flight callout slot. [`callout_external_auth`] takes it by value.
///
/// The binary path takes the slot before the primary gate on every shard,
/// because a random token costs no Argon2 wait and the cap must stop a flood
/// before it reaches the bounded shard-0 inbox. On shard 0 the gate is a sync
/// read, so a backup holds the slot across no await. The HTTP path runs on
/// shard 0 and checks the gate before it takes the slot.
#[derive(Debug)]
pub struct CalloutGuard {
    in_flight: &'static LocalKey<Cell<u32>>,
    // Dropping on another thread would decrement that thread's counter and leak
    // a slot on the thread that acquired it.
    _not_send: PhantomData<*const ()>,
}

impl CalloutGuard {
    /// Take a slot for `credential_type` on this shard thread.
    ///
    /// # Errors
    ///
    /// Returns [`CalloutRefusal::Overloaded`] when `max` slots are in use.
    pub fn acquire(
        credential_type: ExternalAuthCredentialType,
        max: u32,
    ) -> Result<Self, CalloutRefusal> {
        let in_flight = match credential_type {
            ExternalAuthCredentialType::UsernamePassword => &IN_FLIGHT_PASSWORD_CALLOUTS,
            ExternalAuthCredentialType::PersonalAccessToken => &IN_FLIGHT_TOKEN_CALLOUTS,
        };
        let current = in_flight.get();
        if current >= max {
            return Err(CalloutRefusal::Overloaded(current));
        }
        in_flight.set(current + 1);
        Ok(Self {
            in_flight,
            _not_send: PhantomData,
        })
    }
}

impl Drop for CalloutGuard {
    fn drop(&mut self) {
        self.in_flight.set(self.in_flight.get() - 1);
    }
}

fn build_http_client() -> Result<cyper::Client, String> {
    cyper::Client::builder()
        .redirect(cyper::redirect::Policy::none())
        // The service's host is looked up off the shard thread.
        .custom_resolver(iggy_object_store::ShardResolver::default())
        .build()
        .map_err(|e| format!("failed to build HTTP client (missing CA roots?): {e}"))
}

/// This thread's HTTP client for calls to an identity service. It follows no
/// redirects, so a credential never reaches a host that is not configured.
///
/// # Errors
///
/// Returns why the client cannot be built, such as missing CA roots.
pub fn get_http_client() -> Result<cyper::Client, String> {
    HTTP_CLIENT.with(|cell| {
        let mut slot = cell.borrow_mut();
        if let Some(client) = slot.as_ref() {
            return Ok(client.clone());
        }
        let client = build_http_client()?;
        let cloned = client.clone();
        *slot = Some(client);
        Ok(cloned)
    })
}

fn serialize_secret<S: serde::Serializer>(
    value: &SecretString,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(value.expose_secret())
}

/// Transport label for HTTP REST logins, which do not go through the
/// binary `ClientTransportKind` enum. Matches the value documented in
/// config.toml.
pub const HTTP_TRANSPORT: &str = "http";

/// Connection and credential metadata sent to the external auth service.
///
/// Borrows transport metadata and the credential from the caller to avoid
/// copying the secret. `SecretString` redacts itself in `Debug`.
#[derive(Debug, Serialize)]
pub struct ExternalAuthRequest<'a> {
    pub transport: &'a str,
    pub client_address: &'a str,
    pub connection_id: &'a str,
    pub credentials: Credentials<'a>,
}

/// Credential payload for the external auth callout.
///
/// Internally tagged on `"type"` so each variant carries exactly the fields
/// it needs. Future credential kinds (bearer tokens, client certificates)
/// add a variant here without touching the request envelope. The tag matches
/// the `ExternalAuthCredentialType` that gates the variant.
#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Credentials<'a> {
    UsernamePassword {
        username: &'a str,
        #[serde(serialize_with = "serialize_secret")]
        password: &'a SecretString,
    },
    PersonalAccessToken {
        #[serde(serialize_with = "serialize_secret")]
        token: &'a SecretString,
    },
}

impl Credentials<'_> {
    pub(crate) const fn credential_type(&self) -> ExternalAuthCredentialType {
        match self {
            Self::UsernamePassword { .. } => ExternalAuthCredentialType::UsernamePassword,
            Self::PersonalAccessToken { .. } => ExternalAuthCredentialType::PersonalAccessToken,
        }
    }

    /// Terminal error for a login whose credential the callout rejects. It
    /// matches the error of a local rejection of the same credential kind, so
    /// a deny or terminal failure from the primary's callout looks like a
    /// local rejection. Backups, view changes and an unavailable service
    /// answer retryable instead.
    pub(crate) const fn rejection(&self) -> LoginRegisterError {
        match self {
            Self::UsernamePassword { .. } => LoginRegisterError::InvalidCredentials,
            Self::PersonalAccessToken { .. } => LoginRegisterError::InvalidToken,
        }
    }
}

fn default_deny_reason() -> String {
    "denied by external auth".to_owned()
}

/// Decision from the external auth service, deserialized directly from the
/// JSON response. Tagged on `"decision"`.
#[derive(Debug, Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
pub enum ExternalAuthDecision {
    /// Map the caller to a pre-provisioned Iggy user by username.
    Allow { username: String },
    /// Reject the login.
    Deny {
        #[serde(default = "default_deny_reason")]
        reason: String,
    },
}

/// Callout failure (network, timeout, bad response, or rejected request).
///
/// The SDK stores credentials after a successful login and drops them on a
/// terminal failure. Transient variants ([`is_transient`](Self::is_transient))
/// surface as `TransientNotAccepted` so the SDK retries instead of discarding
/// stored credentials during a brief auth-service outage.
#[derive(Debug)]
pub enum ExternalAuthError {
    /// Connect error, TLS failure, or other transport-level fault.
    HttpError(String),
    /// The external service returned 5xx or 429.
    ServiceUnavailable(u16),
    /// The external service returned a non-retryable non-success status (4xx
    /// other than 429).
    HttpStatus(u16),
    Timeout,
    BadResponse(String),
    /// The request was rejected before the callout was made (e.g. credential
    /// too large). Distinguished from `BadResponse` so callers/logs can tell
    /// which side was at fault.
    BadRequest(String),
}

impl ExternalAuthError {
    /// Transient failures are retryable. The caller maps these to
    /// `TransientNotAccepted` so the SDK backs off instead of dropping
    /// stored credentials.
    pub const fn is_transient(&self) -> bool {
        matches!(
            self,
            Self::Timeout | Self::HttpError(_) | Self::ServiceUnavailable(_)
        )
    }
}

impl fmt::Display for ExternalAuthError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::HttpError(msg) => write!(f, "external auth HTTP error: {msg}"),
            Self::ServiceUnavailable(status) => {
                write!(f, "external auth service unavailable: HTTP {status}")
            }
            Self::HttpStatus(status) => {
                write!(f, "external auth non-success status: HTTP {status}")
            }
            Self::Timeout => write!(f, "external auth callout timed out"),
            Self::BadResponse(msg) => write!(f, "external auth bad response: {msg}"),
            Self::BadRequest(msg) => write!(f, "external auth bad request: {msg}"),
        }
    }
}

impl std::error::Error for ExternalAuthError {}

/// Extract `scheme://host` from a URL, dropping path, query, and fragment.
/// Falls back to the full URL if the scheme separator is absent.
fn scheme_and_host(url: &str) -> &str {
    let Some((scheme, rest)) = url.split_once("://") else {
        return url;
    };
    // The authority ends at the first of '/', '?', or '#'.
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    &url[..scheme.len() + 3 + authority_end]
}

/// Boot-time checks that need server-side dependencies (TLS roots, tracing).
/// Called after `Validatable::validate` has checked the config values.
pub fn preflight(config: &ExternalAuthConfig) -> Result<(), crate::server_error::ServerError> {
    if !config.enabled {
        return Ok(());
    }
    // The callout is async and yields while waiting, so a large timeout
    // stalls only this login attempt, not the shard reactor.
    if config.timeout.get_duration().as_secs() > 30 {
        tracing::warn!(
            timeout = %config.timeout,
            "external_auth.timeout is unusually large (> 30 s); \
             a callout stalls that login attempt for its full duration"
        );
    }
    if config.url.starts_with("http://") {
        tracing::warn!(
            url = %scheme_and_host(&config.url),
            "external auth URL uses plain HTTP; credentials will be sent in cleartext"
        );
    }
    // Build a throwaway client to verify system TLS roots are loadable.
    // Each shard thread builds its own later; this catches the failure at
    // boot instead of panicking on the first callout.
    let _: cyper::Client = build_http_client()
        .map_err(|reason| crate::server_error::ServerError::ExternalAuthClient { reason })?;
    Ok(())
}

/// Reject a credential that is too large to send to the service.
///
/// # Errors
///
/// Returns [`ExternalAuthError::BadRequest`] when the username or the secret
/// is longer than the limit.
pub fn validate_credential_size(credentials: &Credentials<'_>) -> Result<(), ExternalAuthError> {
    let secret = match credentials {
        Credentials::UsernamePassword { username, password } => {
            check_credential_len("username", username.len())?;
            password
        }
        Credentials::PersonalAccessToken { token } => token,
    };
    check_credential_len("credential", secret.expose_secret().len())
}

fn check_credential_len(label: &str, len: usize) -> Result<(), ExternalAuthError> {
    if len > MAX_CREDENTIAL_BYTES {
        return Err(ExternalAuthError::BadRequest(format!(
            "{label} too large ({len} bytes, limit {MAX_CREDENTIAL_BYTES})"
        )));
    }
    Ok(())
}

/// Validate the `Allow` decision: username must be present and non-empty.
/// Validated decision: `Allow` carries a guaranteed non-empty username.
#[derive(Debug)]
pub enum ValidatedDecision {
    Allow { username: String },
    Deny { reason: String },
}

fn validate_decision(
    decision: ExternalAuthDecision,
) -> Result<ValidatedDecision, ExternalAuthError> {
    match decision {
        ExternalAuthDecision::Allow { username } => {
            if username.is_empty() {
                return Err(ExternalAuthError::BadResponse(
                    "allow decision has empty username".to_owned(),
                ));
            }
            Ok(ValidatedDecision::Allow { username })
        }
        ExternalAuthDecision::Deny { reason } => Ok(ValidatedDecision::Deny { reason }),
    }
}

/// Call the external auth service and parse the response. `_slot` stays
/// held until the round trip ends.
///
/// # Errors
///
/// Returns [`ExternalAuthError`] on network/timeout/parse failure.
/// Fail-closed: every error variant denies the login.
pub async fn callout_external_auth(
    config: &ExternalAuthConfig,
    request: ExternalAuthRequest<'_>,
    _slot: CalloutGuard,
) -> Result<ValidatedDecision, ExternalAuthError> {
    let client = get_http_client().map_err(ExternalAuthError::HttpError)?;
    let timeout = config.timeout.get_duration();

    let body = serde_json::to_vec(&request)
        .map_err(|e| ExternalAuthError::BadRequest(format!("failed to serialize request: {e}")))?;

    // Single timeout wrapping the entire round-trip (connect + headers +
    // body read) so a slow-drip body cannot extend the window to 2x.
    let round_trip = async {
        let request_builder = client
            .post(&config.url)
            .map_err(|e| ExternalAuthError::HttpError(format!("failed to build request: {e}")))?
            .header("content-type", "application/json")
            .map_err(|e| ExternalAuthError::HttpError(format!("failed to set header: {e}")))?
            .body(body);

        let response = request_builder
            .send()
            .await
            .map_err(|e| ExternalAuthError::HttpError(e.to_string()))?;

        let status = response.status();
        if !status.is_success() {
            let code = status.as_u16();
            return Err(if status.is_server_error() || code == 429 {
                ExternalAuthError::ServiceUnavailable(code)
            } else {
                ExternalAuthError::HttpStatus(code)
            });
        }

        Ok(read_capped_body(response).await?)
    };
    let bytes = compio::time::timeout(timeout, round_trip)
        .await
        .map_err(|_| ExternalAuthError::Timeout)??;

    let decision: ExternalAuthDecision = serde_json::from_slice(&bytes)
        .map_err(|e| ExternalAuthError::BadResponse(format!("invalid JSON: {e}")))?;

    validate_decision(decision)
}

/// Why [`read_capped_body`] returned no body.
#[derive(Debug, Error)]
pub enum BodyReadError {
    #[error("response body too large")]
    TooLarge,
    #[error("body read: {0}")]
    Failed(#[from] cyper::Error),
}

impl From<BodyReadError> for ExternalAuthError {
    fn from(error: BodyReadError) -> Self {
        match error {
            BodyReadError::TooLarge => Self::BadResponse(error.to_string()),
            BodyReadError::Failed(_) => Self::HttpError(error.to_string()),
        }
    }
}

/// Read a response body of at most [`MAX_RESPONSE_BODY_BYTES`].
///
/// # Errors
///
/// Returns [`BodyReadError`] for a longer body or a failed read.
pub async fn read_capped_body(response: cyper::Response) -> Result<Vec<u8>, BodyReadError> {
    if response
        .content_length()
        .is_some_and(|len| len > MAX_RESPONSE_BODY_BYTES as u64)
    {
        return Err(BodyReadError::TooLarge);
    }

    // Stream the body with a running cap so a length-less response cannot
    // OOM the server. Matches the forward.rs pattern.
    let mut buf = Vec::with_capacity(256);
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        if buf.len() + chunk.len() > MAX_RESPONSE_BODY_BYTES {
            return Err(BodyReadError::TooLarge);
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

/// Validate that a pre-provisioned user is eligible for external login:
/// exists, active, not root, carries no unrecognized critical options, and
/// holds the access revision it had at `started_at_op`, when the external
/// verification began. Reused by the trusted-issuer JWT path.
///
/// # Errors
/// Returns the condition the account fails.
pub fn validate_provisioned_account(
    user: Option<&metadata::stm::user::User>,
    started_at_op: u64,
) -> Result<(u32, CredentialProof), AccountRejection> {
    check_account_policy(user.ok_or(AccountRejection::NotFound)?, started_at_op)
}

/// Why a pre-provisioned account was rejected during external verification.
/// Logged for debugging. The caller maps every variant except
/// `CredentialChanged` to the terminal rejection of the credential kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccountRejection {
    NotFound,
    Root,
    Inactive,
    CriticalOptions,
    CredentialChanged,
}

impl std::fmt::Display for AccountRejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NotFound => "user not found",
            Self::Root => "root account cannot sign in through an external service",
            Self::Inactive => "user account is inactive",
            Self::CredentialChanged => "account credentials changed during external verification",
            Self::CriticalOptions => "user has unrecognized critical options",
        })
    }
}

/// Resolve an externally authenticated username to a pre-provisioned Iggy
/// user and log the reason for a refused account. The caller picks the wire
/// error from the credential kind.
///
/// # Errors
/// Returns the account policy that refused the login.
pub fn resolve_username(
    users: &metadata::stm::user::UsersInner,
    username: &str,
    started_at_op: u64,
) -> Result<(u32, CredentialProof), AccountRejection> {
    validate_provisioned_account(users.user_by_name(username), started_at_op).inspect_err(
        |reason| {
            tracing::warn!(username, %reason, "externally verified account rejected");
        },
    )
}

/// The proof names the account's current access revision: the external
/// decision stands in for the password, so a password change or a revocation
/// committed before the Register still refuses it.
fn check_account_policy(
    user: &metadata::stm::user::User,
    started_at_op: u64,
) -> Result<(u32, CredentialProof), AccountRejection> {
    use iggy_common::defaults::DEFAULT_ROOT_USER_ID;
    use iggy_common::{UserStatus, check_critical_options};

    if user.id == DEFAULT_ROOT_USER_ID {
        return Err(AccountRejection::Root);
    }
    if !(1..=started_at_op).contains(&user.access_revision) {
        return Err(AccountRejection::CredentialChanged);
    }
    if user.status != UserStatus::Active {
        return Err(AccountRejection::Inactive);
    }
    if check_critical_options(&user.options).is_err() {
        return Err(AccountRejection::CriticalOptions);
    }
    Ok((
        user.id,
        CredentialProof::account(user.created_at.as_micros(), user.access_revision),
    ))
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use super::*;
    use crate::dispatch::test_support::{TestMux, create_reader_request, prepare_message};
    use iggy_binary_protocol::{Operation, WireEncode};
    use message_bus::installer::conn_info::ClientTransportKind;
    use message_bus::transports::tls::install_default_crypto_provider;
    use metadata::impls::metadata::StreamsFrontend as _;
    use metadata::stm::StateMachine as _;

    /// Deserialize JSON and validate, same as `callout_external_auth` does
    /// after receiving the HTTP body.
    fn parse_response(json: &str) -> Result<ValidatedDecision, ExternalAuthError> {
        let decision: ExternalAuthDecision = serde_json::from_str(json)
            .map_err(|e| ExternalAuthError::BadResponse(format!("invalid JSON: {e}")))?;
        validate_decision(decision)
    }

    // ── request serialization ───────────────────────────────────────

    #[test]
    fn request_username_password_round_trip() {
        let password = SecretString::from("s3cret".to_owned());
        let req = ExternalAuthRequest {
            transport: "tcp",
            client_address: "10.0.0.1:5000",
            connection_id: "0195f4d7-57d3-7c21-a711-08a147ad6c90",
            credentials: Credentials::UsernamePassword {
                username: "alice",
                password: &password,
            },
        };
        let val: serde_json::Value = serde_json::to_value(&req).unwrap();
        assert_eq!(val["transport"], "tcp");
        assert_eq!(val["client_address"], "10.0.0.1:5000");
        assert_eq!(val["connection_id"], "0195f4d7-57d3-7c21-a711-08a147ad6c90");
        let creds = &val["credentials"];
        assert_eq!(creds["type"], "username_password");
        assert_eq!(creds["username"], "alice");
        assert_eq!(creds["password"], "s3cret");
        assert_eq!(creds.as_object().unwrap().len(), 3);
    }

    /// The service of the operator reads these values. The list in
    /// `docs/server/external-authentication.mdx` and `config.toml` must
    /// change with this test.
    #[test]
    fn given_each_transport_when_serialized_should_send_the_documented_value() {
        let password = SecretString::from("s3cret".to_owned());
        let documented = [
            (ClientTransportKind::Tcp.as_str(), "tcp"),
            (ClientTransportKind::TcpTls.as_str(), "tcp_tls"),
            (ClientTransportKind::Ws.as_str(), "ws"),
            (ClientTransportKind::Wss.as_str(), "wss"),
            (ClientTransportKind::Quic.as_str(), "quic"),
            (ClientTransportKind::Ipc.as_str(), "ipc"),
            (HTTP_TRANSPORT, "http"),
        ];
        for (transport, expected) in documented {
            let req = ExternalAuthRequest {
                transport,
                client_address: "127.0.0.1:5000",
                connection_id: "0195f4d7-57d3-7c21-a711-08a147ad6c90",
                credentials: Credentials::UsernamePassword {
                    username: "alice",
                    password: &password,
                },
            };
            let val: serde_json::Value = serde_json::to_value(&req).unwrap();
            assert_eq!(val["transport"], expected);
        }
    }

    #[test]
    fn given_each_credential_when_serialized_should_tag_with_gating_type_name() {
        let secret = SecretString::from("s3cret".to_owned());
        let cases = [
            (
                Credentials::UsernamePassword {
                    username: "alice",
                    password: &secret,
                },
                ExternalAuthCredentialType::UsernamePassword,
                serde_json::json!({
                    "type": "username_password",
                    "username": "alice",
                    "password": "s3cret",
                }),
            ),
            (
                Credentials::PersonalAccessToken { token: &secret },
                ExternalAuthCredentialType::PersonalAccessToken,
                serde_json::json!({"type": "personal_access_token", "token": "s3cret"}),
            ),
        ];
        for (credentials, credential_type, expected) in cases {
            let val = serde_json::to_value(&credentials).unwrap();
            assert_eq!(val, expected);
            assert_eq!(credentials.credential_type(), credential_type);
            assert_eq!(val["type"], credential_type.to_string());
        }
    }

    #[test]
    fn given_oversized_token_when_validating_size_should_reject() {
        let token = SecretString::from("x".repeat(MAX_CREDENTIAL_BYTES + 1));
        let err = validate_credential_size(&Credentials::PersonalAccessToken { token: &token })
            .unwrap_err();
        assert!(matches!(err, ExternalAuthError::BadRequest(_)));
    }

    #[test]
    fn given_debug_format_when_credentials_carry_token_should_redact() {
        let token = SecretString::from("pat-secret".to_owned());
        let rendered = format!("{:?}", Credentials::PersonalAccessToken { token: &token });
        assert!(!rendered.contains("pat-secret"));
    }

    // ── response deserialization: allow ──────────────────────────────

    #[test]
    fn response_allow_with_username() {
        let json = r#"{"decision": "allow", "username": "ext-alice"}"#;
        match parse_response(json).unwrap() {
            ValidatedDecision::Allow { username } => {
                assert_eq!(username, "ext-alice");
            }
            ValidatedDecision::Deny { .. } => panic!("expected Allow, got Deny"),
        }
    }

    #[test]
    fn response_allow_missing_username_should_error() {
        let json = r#"{"decision": "allow"}"#;
        let err = parse_response(json).unwrap_err();
        assert!(
            err.to_string().contains("username"),
            "serde must report the missing field: {err}"
        );
    }

    #[test]
    fn response_allow_empty_username_should_error() {
        let json = r#"{"decision": "allow", "username": ""}"#;
        let err = parse_response(json).unwrap_err();
        assert!(err.to_string().contains("empty username"));
    }

    #[test]
    fn response_allow_with_stray_reason_should_parse() {
        let json = r#"{"decision": "allow", "username": "ext-bob", "reason": "extra"}"#;
        match parse_response(json).unwrap() {
            ValidatedDecision::Allow { username } => {
                assert_eq!(username, "ext-bob");
            }
            ValidatedDecision::Deny { .. } => panic!("expected Allow, got Deny"),
        }
    }

    // ── response deserialization: deny ───────────────────────────────

    #[test]
    fn response_deny_with_reason() {
        let json = r#"{"decision": "deny", "reason": "certificate revoked"}"#;
        match parse_response(json).unwrap() {
            ValidatedDecision::Deny { reason } => {
                assert_eq!(reason, "certificate revoked");
            }
            ValidatedDecision::Allow { .. } => panic!("expected Deny, got Allow"),
        }
    }

    #[test]
    fn response_deny_without_reason_uses_default() {
        let json = r#"{"decision": "deny"}"#;
        match parse_response(json).unwrap() {
            ValidatedDecision::Deny { reason } => {
                assert_eq!(reason, "denied by external auth");
            }
            ValidatedDecision::Allow { .. } => panic!("expected Deny, got Allow"),
        }
    }

    // ── response edge cases ─────────────────────────────────────────

    #[test]
    fn response_unknown_decision_should_fail() {
        let json = r#"{"decision": "pass_through"}"#;
        assert!(parse_response(json).is_err());
    }

    #[test]
    fn response_missing_decision_should_fail() {
        let json = r#"{"username": "alice"}"#;
        assert!(parse_response(json).is_err());
    }

    #[test]
    fn response_extra_fields_accepted() {
        let json = r#"{"decision": "deny", "reason": "no", "audit_id": "abc", "trace": [1,2,3]}"#;
        match parse_response(json).unwrap() {
            ValidatedDecision::Deny { reason } => assert_eq!(reason, "no"),
            ValidatedDecision::Allow { .. } => panic!("expected Deny, got Allow"),
        }
    }

    #[test]
    fn response_empty_object_should_fail() {
        assert!(parse_response("{}").is_err());
    }

    // ── scheme_and_host ────────────────────────────────────────────

    #[test]
    fn scheme_and_host_strips_path_and_query() {
        assert_eq!(
            scheme_and_host("https://auth.example.com/verify?token=secret"),
            "https://auth.example.com"
        );
        assert_eq!(
            scheme_and_host("http://localhost:8080/auth#frag"),
            "http://localhost:8080"
        );
        assert_eq!(scheme_and_host("https://host"), "https://host");
    }

    #[test]
    fn scheme_and_host_does_not_leak_query_at_in_authority() {
        // An '@' in the query must not be mistaken for a userinfo separator.
        assert_eq!(
            scheme_and_host("http://auth.local?next=a@b"),
            "http://auth.local"
        );
    }

    // ── runtime probe ───────────────────────────────────────────────

    #[test]
    fn given_enabled_config_with_https_url_when_probing_runtime_should_accept() {
        install_default_crypto_provider();
        let config = ExternalAuthConfig {
            enabled: true,
            url: "https://auth.example.com/verify".to_owned(),
            ..ExternalAuthConfig::default()
        };
        assert!(preflight(&config).is_ok());
    }

    #[test]
    fn given_enabled_config_with_http_url_when_probing_runtime_should_accept() {
        install_default_crypto_provider();
        let config = ExternalAuthConfig {
            enabled: true,
            url: "http://localhost:8080/auth".to_owned(),
            ..ExternalAuthConfig::default()
        };
        assert!(preflight(&config).is_ok());
    }

    #[test]
    fn request_credentials_nested_under_tagged_envelope() {
        let password = SecretString::from("pw".to_owned());
        let req = ExternalAuthRequest {
            transport: "http",
            client_address: "10.0.0.1:443",
            connection_id: "00000000-0000-0000-0000-000000000001",
            credentials: Credentials::UsernamePassword {
                username: "bob",
                password: &password,
            },
        };
        let json = serde_json::to_string(&req).unwrap();
        assert!(json.contains("\"credentials\":{"));
        assert!(json.contains("\"type\":\"username_password\""));
    }

    // ── callout guard ──────────────────────────────────────────────

    #[test]
    fn given_guard_at_capacity_when_acquired_should_return_overloaded() {
        const CAP: u32 = 4;
        const TOKEN: ExternalAuthCredentialType = ExternalAuthCredentialType::PersonalAccessToken;

        let mut guards = Vec::with_capacity(CAP as usize);
        for _ in 0..CAP {
            guards.push(CalloutGuard::acquire(TOKEN, CAP).expect("acquire must succeed below cap"));
        }

        let err = CalloutGuard::acquire(TOKEN, CAP).unwrap_err();
        assert!(matches!(err, CalloutRefusal::Overloaded(CAP)));

        let _password = CalloutGuard::acquire(ExternalAuthCredentialType::UsernamePassword, CAP)
            .expect("token callouts must not take password slots");

        // Drop one guard and verify the next acquire succeeds.
        guards.pop();
        let _recovered =
            CalloutGuard::acquire(TOKEN, CAP).expect("acquire must succeed after drop");

        drop(guards);
    }

    #[test]
    fn given_refusals_within_interval_when_recorded_should_warn_once_and_count_the_rest() {
        const INTERVAL: Duration = Duration::from_secs(10);
        let start = Instant::now();
        let mut throttle = WarnThrottle::new();

        assert_eq!(throttle.record(start, INTERVAL), Some(0));
        assert_eq!(
            throttle.record(start + Duration::from_secs(1), INTERVAL),
            None
        );
        assert_eq!(
            throttle.record(start + Duration::from_secs(9), INTERVAL),
            None
        );
        assert_eq!(throttle.record(start + INTERVAL, INTERVAL), Some(2));
        assert_eq!(throttle.record(start + INTERVAL * 2, INTERVAL), Some(0));
    }

    #[test]
    fn given_transient_errors_when_checked_should_report_transient() {
        assert!(ExternalAuthError::Timeout.is_transient());
        assert!(ExternalAuthError::HttpError("connection refused".to_owned()).is_transient());
        assert!(ExternalAuthError::ServiceUnavailable(503).is_transient());
        assert!(ExternalAuthError::ServiceUnavailable(429).is_transient());
    }

    #[test]
    fn given_terminal_errors_when_checked_should_not_report_transient() {
        assert!(!ExternalAuthError::HttpStatus(401).is_transient());
        assert!(!ExternalAuthError::BadResponse("bad json".to_owned()).is_transient());
        assert!(!ExternalAuthError::BadRequest("too large".to_owned()).is_transient());
    }

    // ── account validation ─────────────────────────────────────────

    fn test_user(id: u32, status: iggy_common::UserStatus) -> metadata::stm::user::User {
        metadata::stm::user::User {
            id,
            status,
            access_revision: 1,
            created_at: iggy_common::IggyTimestamp::from(1_700_000_000_000_000),
            ..metadata::stm::user::User::default()
        }
    }

    #[test]
    fn given_absent_user_when_validating_account_should_reject() {
        assert_eq!(
            validate_provisioned_account(None, 1),
            Err(AccountRejection::NotFound)
        );
    }

    #[test]
    fn given_root_user_when_validating_account_should_reject() {
        let root = test_user(
            iggy_common::defaults::DEFAULT_ROOT_USER_ID,
            iggy_common::UserStatus::Active,
        );
        assert_eq!(
            validate_provisioned_account(Some(&root), 1),
            Err(AccountRejection::Root)
        );
    }

    #[test]
    fn given_inactive_user_when_validating_account_should_reject() {
        let inactive = test_user(1, iggy_common::UserStatus::Inactive);
        assert_eq!(
            validate_provisioned_account(Some(&inactive), 1),
            Err(AccountRejection::Inactive)
        );
    }

    #[test]
    fn given_external_verification_in_flight_when_account_revision_changes_should_require_a_new_decision()
     {
        let mut user = test_user(1, iggy_common::UserStatus::Active);
        user.access_revision = 12;
        assert_eq!(
            validate_provisioned_account(Some(&user), 11),
            Err(AccountRejection::CredentialChanged)
        );
        assert!(validate_provisioned_account(Some(&user), 12).is_ok());
    }

    #[test]
    fn given_revision_moved_during_verification_when_resolving_username_should_refuse_as_retryable()
    {
        let mux_stm = TestMux::default();
        mux_stm.users().ensure_root_user("root", "hash");
        // The reader commits at op 1, so it holds revision 1.
        mux_stm
            .update(prepare_message(
                Operation::CreateUser,
                1,
                1,
                &create_reader_request().to_bytes(),
            ))
            .expect("the reader commits");
        let resolve = |username: &str, started_at_op| {
            mux_stm
                .users()
                .read(|users| resolve_username(users, username, started_at_op))
                .map(|_| ())
        };

        assert_eq!(
            resolve("reader", 0),
            Err(AccountRejection::CredentialChanged)
        );
        assert_eq!(resolve("reader", 1), Ok(()));
        assert_eq!(resolve("root", 1), Err(AccountRejection::Root));
        assert_eq!(resolve("nobody", 1), Err(AccountRejection::NotFound));
    }

    #[test]
    fn given_active_user_when_validating_account_should_accept() {
        let active = test_user(1, iggy_common::UserStatus::Active);
        let result = validate_provisioned_account(Some(&active), 1);
        assert_eq!(result.map(|(user_id, _)| user_id), Ok(1));
    }

    #[test]
    fn given_user_with_critical_options_when_validating_account_should_reject() {
        use iggy_common::{HeaderKey, HeaderValue, OptionKey, OptionValue, ResourceOptions};
        let mut user = test_user(2, iggy_common::UserStatus::Active);
        user.options = ResourceOptions::from([
            (
                HeaderKey::from(OptionKey::CriticalKeys),
                OptionValue::explicit(HeaderValue::try_from("a_future_key").expect("marker fits")),
            ),
            (
                HeaderKey::try_from("a_future_key").expect("key fits"),
                OptionValue::explicit(HeaderValue::from(7u64)),
            ),
        ]);
        assert_eq!(
            validate_provisioned_account(Some(&user), 1),
            Err(AccountRejection::CriticalOptions)
        );
    }
}
