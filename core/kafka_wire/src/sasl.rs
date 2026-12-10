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

//! SASL mechanism parsing, the per-connection authentication state machine, and the response
//! encoders for its two API keys.
//!
//! Pure and synchronous: nothing here performs I/O or talks to Iggy. Verifying the credentials
//! this module extracts is the caller's job, which keeps the state machine unit-testable and
//! keeps `handle_request_bounded` free of an `async` signature its ~70 call sites would inherit.
//!
//! See `gateways/kafka/docs/AUTHENTICATION.md` for the decisions this implements.

use std::fmt::{Display, Formatter};

use bytes::Bytes;
use kafka_protocol::messages::{SaslAuthenticateResponse, SaslHandshakeResponse};
use kafka_protocol::protocol::StrBytes;

use crate::codec::encode_message;
use crate::error::Result as EncodeResult;
use std::str::FromStr;

use secrecy::SecretString;

use crate::api::{API_KEY_API_VERSIONS, API_KEY_SASL_AUTHENTICATE, API_KEY_SASL_HANDSHAKE};

/// Mechanisms this gateway can answer for.
///
/// `PLAIN` alone, and not by preference: Iggy stores one Argon2 hash per user, while SCRAM
/// requires the server to hold PBKDF2-derived keys and to send the salt and iteration count to
/// the client. Neither is derivable from an Argon2 hash, so SCRAM needs credential storage that
/// does not exist. `gateways/kafka/docs/AUTHENTICATION.md` has the full argument.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SaslMechanism {
    /// `PLAIN` (RFC 4616): the user name and the password in one token.
    Plain,
}

impl SaslMechanism {
    pub(crate) const PLAIN: &'static str = "PLAIN";

    /// Mechanism names advertised in a `SaslHandshake` response, in preference order.
    #[must_use]
    pub const fn advertised() -> &'static [&'static str] {
        &[Self::PLAIN]
    }
}

impl FromStr for SaslMechanism {
    type Err = SaslError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            Self::PLAIN => Ok(Self::Plain),
            _ => Err(SaslError::UnsupportedMechanism),
        }
    }
}

impl Display for SaslMechanism {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Plain => f.write_str(Self::PLAIN),
        }
    }
}

/// Why a SASL exchange could not proceed.
///
/// Deliberately coarse on the credential path: every malformed-PLAIN case collapses to
/// [`Self::MalformedInitialResponse`] so nothing downstream can accidentally tell a client which
/// half of its credentials was wrong.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SaslError {
    /// The client named a mechanism other than `PLAIN`.
    UnsupportedMechanism,
    /// The PLAIN token is malformed, in any of the ways that [`parse_plain`] lists.
    MalformedInitialResponse,
}

/// Credentials carried by a PLAIN initial response, forwarded to an Iggy login unchanged.
///
/// No `Debug`: the whole point is that this never reaches a log. `SecretString` would redact the
/// password on its own, but the username is equally sensitive as a user-enumeration signal.
pub struct PlainCredentials {
    /// The authcid of the token, never empty.
    pub username: String,
    /// The passwd of the token, never empty.
    pub password: SecretString,
}

/// Parses a SASL/PLAIN initial response: `authzid NUL authcid NUL passwd` (RFC 4616).
///
/// Mirrors Kafka's own `PlainSaslServer`: exactly two separators, a non-empty authcid and passwd,
/// and an authzid that is either empty or identical to the authcid. Iggy has no notion of one
/// user acting as another, so a differing authzid is rejected rather than ignored.
///
/// # Errors
///
/// Returns [`SaslError::MalformedInitialResponse`] for any violation of the above, including
/// invalid UTF-8.
pub fn parse_plain(auth_bytes: &[u8]) -> Result<PlainCredentials, SaslError> {
    let mut parts = auth_bytes.split(|&byte| byte == 0);
    let (Some(acting_as), Some(login), Some(secret), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(SaslError::MalformedInitialResponse);
    };

    let acting_as =
        std::str::from_utf8(acting_as).map_err(|_| SaslError::MalformedInitialResponse)?;
    let login = std::str::from_utf8(login).map_err(|_| SaslError::MalformedInitialResponse)?;
    let secret = std::str::from_utf8(secret).map_err(|_| SaslError::MalformedInitialResponse)?;

    if login.is_empty() || secret.is_empty() {
        return Err(SaslError::MalformedInitialResponse);
    }
    if !acting_as.is_empty() && acting_as != login {
        return Err(SaslError::MalformedInitialResponse);
    }

    Ok(PlainCredentials {
        username: login.to_string(),
        password: SecretString::from(secret.to_string()),
    })
}

/// Where one connection stands in the SASL exchange.
///
/// A connection on a gateway with SASL disabled is created [`Self::Authenticated`], so the
/// dispatch path has no second "is SASL on" question to ask.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SaslState {
    /// No mechanism negotiated yet. `api_versions_answered` counts the pre-authentication
    /// `ApiVersions` frames this connection has already been answered, capped by
    /// [`MAX_PRE_AUTH_API_VERSIONS`].
    AwaitHandshake {
        /// The `ApiVersions` frames answered so far, at most [`MAX_PRE_AUTH_API_VERSIONS`].
        api_versions_answered: u8,
    },
    /// A v1 handshake negotiated the mechanism. The token comes in a `SaslAuthenticate` request.
    AwaitToken(SaslMechanism),
    /// A v0 handshake negotiated the mechanism. The next frame is the bare token, with no request
    /// header (KIP-152), so the connection loop reads it before it parses any header, and it never
    /// reaches [`Self::classify`].
    AwaitRawToken(SaslMechanism),
    /// The credentials passed, or SASL is off. A SASL request gets `ILLEGAL_SASL_STATE`, and any
    /// other goes to the ordinary dispatch.
    Authenticated,
}

impl SaslState {
    /// Starting state for a connection that must authenticate.
    #[must_use]
    pub const fn new() -> Self {
        Self::AwaitHandshake {
            api_versions_answered: 0,
        }
    }

    /// The state after a `SaslHandshake` at `api_version` negotiated `mechanism`. The version
    /// selects how the token comes (KIP-152): v0 in a bare length-prefixed frame, v1 in a
    /// `SaslAuthenticate` request.
    #[must_use]
    pub const fn awaiting_token(mechanism: SaslMechanism, api_version: i16) -> Self {
        if api_version == 0 {
            Self::AwaitRawToken(mechanism)
        } else {
            Self::AwaitToken(mechanism)
        }
    }

    /// Whether the next frame is a bare token rather than a request.
    #[must_use]
    pub const fn awaits_raw_token(self) -> bool {
        matches!(self, Self::AwaitRawToken(_))
    }

    /// Records one answered pre-authentication `ApiVersions`.
    ///
    /// Every answer counts, whatever error code it carries. Counting only usable answers lets a
    /// peer repeat a version this gateway refuses for as long as it likes, and each frame resets
    /// the pre-authentication read budget, so the connection holds a `max_connections` permit with
    /// it.
    pub const fn count_api_versions_answer(&mut self) {
        if let Self::AwaitHandshake {
            api_versions_answered,
        } = self
        {
            *api_versions_answered = api_versions_answered.saturating_add(1);
        }
    }
}

impl Default for SaslState {
    fn default() -> Self {
        Self::new()
    }
}

/// What the connection loop should do with a frame, given the state it arrived in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SaslAction {
    /// Hand the frame to the ordinary request dispatch.
    Dispatch,
    /// Answer a `SaslHandshake` for this mechanism and advance to the state that
    /// [`SaslState::awaiting_token`] names for its version.
    AcceptHandshake(SaslMechanism),
    /// Answer a `SaslHandshake` with `UNSUPPORTED_SASL_MECHANISM`, then close.
    RejectMechanism,
    /// A `SaslHandshake` above [`SASL_HANDSHAKE_VERSION`], or below 0. No response schema exists
    /// at that version, so close without an answer.
    RejectHandshakeVersion,
    /// Parse the frame as a `SaslAuthenticate` token and verify the credentials it carries.
    Authenticate,
    /// A `SaslAuthenticate` above [`SASL_AUTHENTICATE_MAX_VERSION`]. No response schema exists at
    /// the version the client asked for, so there is nothing parseable to send.
    RejectAuthenticateVersion,
    /// Wrong request for this state. Answer `ILLEGAL_SASL_STATE` shaped for the key, then close.
    IllegalState,
    /// Wrong request, but not fatal: a SASL request on an already-authenticated connection gets
    /// `ILLEGAL_SASL_STATE` and keeps the connection, matching a real broker.
    IllegalStateKeepOpen,
    /// A pre-authentication `ApiVersions` within this connection's allowance. Answer it, then
    /// count it with [`SaslState::count_api_versions_answer`].
    DispatchPreAuthApiVersions,
}

/// Pre-authentication `ApiVersions` frames one connection may be answered.
///
/// Two, not the single frame a conformant exchange needs. A client that opens above this gateway's
/// ceiling is answered `UNSUPPORTED_VERSION` in a v0 body and retries lower (KIP-511), so the
/// downgrade costs a second frame before the handshake.
pub const MAX_PRE_AUTH_API_VERSIONS: u8 = 2;

/// Highest `SaslHandshake` version accepted. See [`SaslAction::RejectHandshakeVersion`].
pub const SASL_HANDSHAKE_VERSION: i16 = 1;

/// What the gateway sends back for a bare token that it accepts after a v0 handshake.
///
/// It is the empty server token that completes PLAIN, in a length-prefixed frame. A rejected token
/// gets no answer, and the connection closes, as a Kafka broker does it. kafka-python and Sarama
/// wait for exactly these four bytes.
pub const RAW_TOKEN_ACCEPTED: [u8; 4] = [0; 4];

/// Highest `SaslAuthenticate` version accepted, matching what `ApiVersions` advertises.
///
/// Checked in [`SaslState::classify`] rather than left to the decoder. Without it an out-of-range
/// version reaches the credential path, fails to decode, and is reported as an authentication
/// failure, which tells the client its credentials were wrong when the real problem is that it
/// asked at a version this gateway does not speak.
pub const SASL_AUTHENTICATE_MAX_VERSION: i16 = 2;

impl SaslState {
    /// Whether the connection is past the SASL exchange, so its requests go to the dispatch.
    #[must_use]
    pub const fn is_authenticated(self) -> bool {
        matches!(self, Self::Authenticated)
    }

    /// Classifies an incoming frame without consuming it.
    ///
    /// `mechanism` is the name carried by a `SaslHandshake` body, already decoded by the caller,
    /// and is ignored for every other key.
    #[must_use]
    pub fn classify(self, api_key: i16, api_version: i16, mechanism: Option<&str>) -> SaslAction {
        match (self, api_key) {
            (Self::Authenticated, API_KEY_SASL_HANDSHAKE | API_KEY_SASL_AUTHENTICATE) => {
                SaslAction::IllegalStateKeepOpen
            }
            (Self::Authenticated, _) => SaslAction::Dispatch,
            // A real broker allows exactly one ApiVersions before the handshake
            // (`SaslServerAuthenticator` moves out of `HANDSHAKE_OR_VERSIONS_REQUEST` after
            // answering one); the allowance here covers the KIP-511 downgrade retry on top of it.
            // Allowing an unlimited number lets a connection that never authenticates hold a
            // `max_connections` permit forever, because each frame resets the pre-authentication
            // read budget.
            (
                Self::AwaitHandshake {
                    api_versions_answered,
                },
                API_KEY_API_VERSIONS,
            ) if api_versions_answered < MAX_PRE_AUTH_API_VERSIONS => {
                SaslAction::DispatchPreAuthApiVersions
            }
            (Self::AwaitHandshake { .. }, API_KEY_SASL_HANDSHAKE) => {
                if (0..=SASL_HANDSHAKE_VERSION).contains(&api_version) {
                    mechanism
                        .and_then(|name| SaslMechanism::from_str(name).ok())
                        .map_or(SaslAction::RejectMechanism, SaslAction::AcceptHandshake)
                } else {
                    SaslAction::RejectHandshakeVersion
                }
            }
            (Self::AwaitToken(_), API_KEY_SASL_AUTHENTICATE) => {
                if (0..=SASL_AUTHENTICATE_MAX_VERSION).contains(&api_version) {
                    SaslAction::Authenticate
                } else {
                    SaslAction::RejectAuthenticateVersion
                }
            }
            // Fail closed. A state or key combination not named above is a protocol violation, and
            // a future state added without a rule here must not fall through to `Dispatch`.
            _ => SaslAction::IllegalState,
        }
    }
}

// ── Response encoders ──────────────────────────────────────────────────────────

/// `SaslHandshake` response: the outcome plus the mechanisms this gateway enables.
///
/// The mechanism list is sent on every outcome, not just success. A client that asked for an
/// unsupported mechanism prints the list to tell its operator what to configure instead, so
/// omitting it on the error path turns a fixable misconfiguration into an opaque failure.
///
/// # Errors
///
/// Returns an error when `kafka_protocol` cannot encode the response at `version`.
pub fn encode_sasl_handshake_response(
    version: i16,
    error_code: i16,
    mechanisms: &[&str],
) -> EncodeResult<Bytes> {
    let resp = SaslHandshakeResponse::default()
        .with_error_code(error_code)
        .with_mechanisms(
            mechanisms
                .iter()
                .map(|name| StrBytes::from_string((*name).to_string()))
                .collect(),
        );
    encode_message(&resp, version, 64)
}

/// `SaslAuthenticate` response.
///
/// `session_lifetime_ms` is always 0, meaning the session never needs re-authenticating (KIP-368).
/// That is not only a simplification: Iggy's sole correct re-authentication is logout followed by
/// login, which drops and re-mints the session, and re-login on a still-bound connection takes a
/// replay branch that reports the new user while leaving the server bound to the old one. Until
/// that is resolved, promising a finite lifetime would promise something unsafe to deliver.
///
/// `auth_bytes` is empty on success, which is what PLAIN's server completion looks like.
///
/// # Errors
///
/// Returns an error when `kafka_protocol` cannot encode the response at `version`.
pub fn encode_sasl_authenticate_response(
    version: i16,
    error_code: i16,
    error_message: Option<&str>,
) -> EncodeResult<Bytes> {
    let resp = SaslAuthenticateResponse::default()
        .with_error_code(error_code)
        .with_error_message(error_message.map(|msg| StrBytes::from_string(msg.to_string())))
        .with_auth_bytes(Bytes::new())
        .with_session_lifetime_ms(0);
    encode_message(&resp, version, 64)
}

#[cfg(test)]
mod tests {
    use secrecy::ExposeSecret;

    use super::*;
    use bytes::Buf;
    use kafka_protocol::protocol::Decodable;

    use crate::api::{ERROR_SASL_AUTHENTICATION_FAILED, ERROR_UNSUPPORTED_SASL_MECHANISM};

    fn plain(payload: &[u8]) -> Result<PlainCredentials, SaslError> {
        parse_plain(payload)
    }

    #[test]
    fn given_a_well_formed_plain_payload_when_parsed_should_yield_credentials() {
        let creds = plain(b"\0alice\0s3cret").expect("well-formed PLAIN payload");
        assert_eq!(creds.username, "alice");
        assert_eq!(creds.password.expose_secret(), "s3cret");
    }

    #[test]
    fn given_an_authzid_equal_to_the_authcid_when_parsed_should_be_accepted() {
        let creds = plain(b"alice\0alice\0s3cret").expect("authzid may repeat the authcid");
        assert_eq!(creds.username, "alice");
    }

    #[test]
    fn given_an_authzid_naming_another_user_when_parsed_should_be_rejected() {
        assert_eq!(
            plain(b"root\0alice\0s3cret").err(),
            Some(SaslError::MalformedInitialResponse),
            "Iggy has no impersonation, so a differing authzid must not be silently ignored"
        );
    }

    #[test]
    fn given_a_password_containing_a_separator_when_parsed_should_be_rejected() {
        // Four fields, not three. Splitting on the first two separators and keeping the rest
        // would let a password smuggle structure into the payload.
        assert_eq!(
            plain(b"\0alice\0s3c\0ret").err(),
            Some(SaslError::MalformedInitialResponse)
        );
    }

    #[test]
    fn given_an_empty_username_or_password_when_parsed_should_be_rejected() {
        assert_eq!(
            plain(b"\0\0s3cret").err(),
            Some(SaslError::MalformedInitialResponse)
        );
        assert_eq!(
            plain(b"\0alice\0").err(),
            Some(SaslError::MalformedInitialResponse)
        );
    }

    #[test]
    fn given_too_few_separators_when_parsed_should_be_rejected() {
        assert_eq!(
            plain(b"alice\0s3cret").err(),
            Some(SaslError::MalformedInitialResponse)
        );
        assert_eq!(plain(b"").err(), Some(SaslError::MalformedInitialResponse));
    }

    #[test]
    fn given_invalid_utf8_when_parsed_should_be_rejected() {
        assert_eq!(
            plain(&[0x00, 0xff, 0xfe, 0x00, b'p']).err(),
            Some(SaslError::MalformedInitialResponse)
        );
    }

    #[test]
    fn given_an_unknown_mechanism_name_when_parsed_should_be_rejected() {
        assert_eq!(
            SaslMechanism::from_str("SCRAM-SHA-256").err(),
            Some(SaslError::UnsupportedMechanism)
        );
        assert_eq!(
            SaslMechanism::from_str("plain").err(),
            Some(SaslError::UnsupportedMechanism),
            "mechanism names are case-sensitive on the wire"
        );
        assert_eq!(SaslMechanism::from_str("PLAIN"), Ok(SaslMechanism::Plain));
    }

    #[test]
    fn given_await_handshake_when_api_versions_arrives_should_dispatch() {
        let state = SaslState::new();
        assert_eq!(
            state.classify(API_KEY_API_VERSIONS, 3, None),
            SaslAction::DispatchPreAuthApiVersions
        );
    }

    #[test]
    fn given_a_spent_api_versions_allowance_should_refuse_the_next_one() {
        // A real broker allows one and the KIP-511 downgrade retry needs a second. Past that, a
        // client that never authenticates keeps resetting the pre-auth read budget and holds a
        // connection permit indefinitely.
        let mut state = SaslState::new();
        for _ in 0..MAX_PRE_AUTH_API_VERSIONS {
            assert_eq!(
                state.classify(API_KEY_API_VERSIONS, 3, None),
                SaslAction::DispatchPreAuthApiVersions
            );
            state.count_api_versions_answer();
        }
        assert_eq!(
            state.classify(API_KEY_API_VERSIONS, 3, None),
            SaslAction::IllegalState
        );
    }

    #[test]
    fn given_await_handshake_when_a_normal_request_arrives_should_be_illegal_state() {
        let state = SaslState::new();
        assert_eq!(state.classify(0, 9, None), SaslAction::IllegalState);
        assert_eq!(state.classify(1, 12, None), SaslAction::IllegalState);
        assert_eq!(
            state.classify(API_KEY_SASL_AUTHENTICATE, 2, None),
            SaslAction::IllegalState,
            "a token before a handshake has no negotiated mechanism to parse against"
        );
    }

    #[test]
    fn given_await_handshake_when_handshake_v0_offers_plain_should_accept_it() {
        let state = SaslState::new();
        assert_eq!(
            state.classify(API_KEY_SASL_HANDSHAKE, 0, Some("PLAIN")),
            SaslAction::AcceptHandshake(SaslMechanism::Plain),
            "Sarama up to 1.40.1, kafka-python 2.0.2 and aiokafka up to 0.12 send v0"
        );
        assert_eq!(
            state.classify(API_KEY_SASL_HANDSHAKE, 0, Some("GSSAPI")),
            SaslAction::RejectMechanism
        );
    }

    #[test]
    fn given_a_handshake_outside_the_known_versions_should_reject_the_version() {
        let state = SaslState::new();
        for version in [-1, SASL_HANDSHAKE_VERSION + 1] {
            assert_eq!(
                state.classify(API_KEY_SASL_HANDSHAKE, version, Some("PLAIN")),
                SaslAction::RejectHandshakeVersion,
                "v{version} has no response schema"
            );
        }
    }

    #[test]
    fn given_a_negotiated_mechanism_should_await_the_token_framing_of_the_handshake_version() {
        assert_eq!(
            SaslState::awaiting_token(SaslMechanism::Plain, 0),
            SaslState::AwaitRawToken(SaslMechanism::Plain)
        );
        assert_eq!(
            SaslState::awaiting_token(SaslMechanism::Plain, 1),
            SaslState::AwaitToken(SaslMechanism::Plain)
        );
        assert!(SaslState::AwaitRawToken(SaslMechanism::Plain).awaits_raw_token());
        assert!(!SaslState::AwaitToken(SaslMechanism::Plain).awaits_raw_token());
        assert!(!SaslState::new().awaits_raw_token());
        assert!(!SaslState::Authenticated.awaits_raw_token());
    }

    #[test]
    fn given_await_raw_token_when_a_request_is_classified_should_be_illegal_state() {
        // The connection loop reads the bare token before it parses a header, so a request
        // classified in this state means that the loop skipped that step. Fail closed.
        let state = SaslState::AwaitRawToken(SaslMechanism::Plain);
        for (api_key, api_version) in [
            (API_KEY_SASL_AUTHENTICATE, 1),
            (API_KEY_API_VERSIONS, 3),
            (0, 9),
        ] {
            assert_eq!(
                state.classify(api_key, api_version, None),
                SaslAction::IllegalState
            );
        }
    }

    #[test]
    fn given_await_handshake_when_the_mechanism_is_unknown_should_reject_it() {
        let state = SaslState::new();
        assert_eq!(
            state.classify(API_KEY_SASL_HANDSHAKE, 1, Some("GSSAPI")),
            SaslAction::RejectMechanism
        );
        assert_eq!(
            state.classify(API_KEY_SASL_HANDSHAKE, 1, None),
            SaslAction::RejectMechanism
        );
    }

    #[test]
    fn given_await_handshake_when_plain_is_offered_should_accept_it() {
        let state = SaslState::new();
        assert_eq!(
            state.classify(API_KEY_SASL_HANDSHAKE, 1, Some("PLAIN")),
            SaslAction::AcceptHandshake(SaslMechanism::Plain)
        );
    }

    #[test]
    fn given_await_token_when_the_version_is_out_of_range_should_reject_the_version() {
        // Not a credential failure. Reporting one would send the operator to check a password
        // when the client simply asked at a version this gateway does not speak.
        let state = SaslState::AwaitToken(SaslMechanism::Plain);
        assert_eq!(
            state.classify(API_KEY_SASL_AUTHENTICATE, 3, None),
            SaslAction::RejectAuthenticateVersion
        );
        assert_eq!(
            state.classify(API_KEY_SASL_AUTHENTICATE, -1, None),
            SaslAction::RejectAuthenticateVersion
        );
    }

    #[test]
    fn given_await_token_when_every_supported_version_arrives_should_authenticate() {
        let state = SaslState::AwaitToken(SaslMechanism::Plain);
        for version in 0..=SASL_AUTHENTICATE_MAX_VERSION {
            assert_eq!(
                state.classify(API_KEY_SASL_AUTHENTICATE, version, None),
                SaslAction::Authenticate,
                "v{version} is advertised, so it must be accepted"
            );
        }
    }

    #[test]
    fn given_await_token_when_a_token_arrives_should_authenticate() {
        let state = SaslState::AwaitToken(SaslMechanism::Plain);
        assert_eq!(
            state.classify(API_KEY_SASL_AUTHENTICATE, 2, None),
            SaslAction::Authenticate
        );
    }

    #[test]
    fn given_await_token_when_anything_else_arrives_should_be_illegal_state() {
        let state = SaslState::AwaitToken(SaslMechanism::Plain);
        assert_eq!(state.classify(0, 9, None), SaslAction::IllegalState);
        assert_eq!(
            state.classify(API_KEY_API_VERSIONS, 3, None),
            SaslAction::IllegalState,
            "a second ApiVersions mid-exchange is a protocol violation, not a probe"
        );
        assert_eq!(
            state.classify(API_KEY_SASL_HANDSHAKE, 1, Some("PLAIN")),
            SaslAction::IllegalState
        );
    }

    #[test]
    fn given_authenticated_when_normal_requests_arrive_should_dispatch() {
        let state = SaslState::Authenticated;
        assert!(state.is_authenticated());
        assert_eq!(state.classify(0, 9, None), SaslAction::Dispatch);
        assert_eq!(
            state.classify(API_KEY_API_VERSIONS, 3, None),
            SaslAction::Dispatch,
            "the Java client sends ApiVersions again after authenticating"
        );
    }

    #[test]
    fn given_authenticated_when_a_sasl_request_arrives_should_not_close_the_connection() {
        let state = SaslState::Authenticated;
        assert_eq!(
            state.classify(API_KEY_SASL_HANDSHAKE, 1, Some("PLAIN")),
            SaslAction::IllegalStateKeepOpen
        );
        assert_eq!(
            state.classify(API_KEY_SASL_AUTHENTICATE, 2, None),
            SaslAction::IllegalStateKeepOpen
        );
    }

    #[test]
    fn handshake_response_carries_the_mechanism_list_at_every_version() {
        for version in 0..=SASL_HANDSHAKE_VERSION {
            let mut body = encode_sasl_handshake_response(
                version,
                ERROR_UNSUPPORTED_SASL_MECHANISM,
                &["PLAIN"],
            )
            .unwrap();
            let decoded = SaslHandshakeResponse::decode(&mut body, version).unwrap();
            assert!(!body.has_remaining(), "v{version}");
            assert_eq!(decoded.error_code, ERROR_UNSUPPORTED_SASL_MECHANISM);
            assert_eq!(decoded.mechanisms, vec![StrBytes::from_static_str("PLAIN")]);
        }
    }

    #[test]
    fn authenticate_response_keeps_the_message_null_and_the_session_unbounded() {
        for version in 0..=SASL_AUTHENTICATE_MAX_VERSION {
            let mut body =
                encode_sasl_authenticate_response(version, ERROR_SASL_AUTHENTICATION_FAILED, None)
                    .unwrap();
            let decoded = SaslAuthenticateResponse::decode(&mut body, version).unwrap();
            assert!(!body.has_remaining(), "v{version}");
            assert_eq!(decoded.error_code, ERROR_SASL_AUTHENTICATION_FAILED);
            assert!(decoded.error_message.is_none(), "v{version}");
            assert!(decoded.auth_bytes.is_empty());
            assert_eq!(decoded.session_lifetime_ms, 0);
        }
        let mut body = encode_sasl_authenticate_response(
            SASL_AUTHENTICATE_MAX_VERSION,
            ERROR_SASL_AUTHENTICATION_FAILED,
            Some("bad credentials"),
        )
        .unwrap();
        let decoded =
            SaslAuthenticateResponse::decode(&mut body, SASL_AUTHENTICATE_MAX_VERSION).unwrap();
        assert_eq!(decoded.error_message.as_deref(), Some("bad credentials"));
    }
}
