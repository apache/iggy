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

//! Bearer-credential and JSON body extractors for protected shard-0 HTTP
//! routes.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Formatter;
use std::net::IpAddr;
use std::rc::Rc;

use axum::Json;
use axum::body::{Body, Bytes};
use axum::extract::rejection::JsonRejection;
use axum::extract::{ConnectInfo, FromRequest, FromRequestParts, Request};
use axum::http::header::AUTHORIZATION;
use axum::http::request::Parts;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use consensus::MetadataHandle;
use iggy_binary_protocol::requests::users::login_register::CredentialProof;
use iggy_common::{
    IggyError, OptionInputValue, OptionsUpdate, PersonalAccessToken, RESET_FIELD, SendMessages,
    erase_buffer,
};
use send_wrapper::SendWrapper;
use serde::Deserializer as _;
use serde::de::{DeserializeOwned, Error as _, IgnoredAny, MapAccess, Visitor};
use tracing::debug;

use super::HttpState;
use super::error::{AuthError, PartitionWriteError, WriteError};
use super::jwt::TokenSubject;
use super::session::HttpSession;
use super::state::HttpInner;
use crate::dispatch::session_ops::verify_pat_credentials_with_expiry;
use crate::http::ClientAddr;
use crate::http::state::ensure_active_user;

/// Bearer scheme prefix in the `Authorization` header.
const BEARER: &str = "Bearer ";

/// Key-space prefixes: a JWT `jti` and a PAT hash live in disjoint namespaces
/// so the two credential kinds can never collide on the same table key.
const JWT_KEY_PREFIX: &str = "jwt:";
const PAT_KEY_PREFIX: &str = "pat:";

/// What [`resolve_credential`] proved about a bearer: the JWT id when it is a
/// JWT, the account behind it, what the credential proved about that account
/// and its expiry in Unix microseconds. The partition route layer stores it in
/// the request extensions for the extractor behind it.
#[derive(Clone)]
pub(in crate::http) struct VerifiedBearer {
    pub jwt_id: Option<String>,
    pub trusted_issuer: bool,
    pub user_id: u32,
    pub credential: CredentialProof,
    pub expiry: u64,
}

/// Resolved caller identity for a protected write route: the shared VSR
/// session established once per presenting credential (it carries the
/// authenticated user id).
pub struct Authenticated {
    /// Per-credential VSR session. The write path reads its client id and
    /// session number and serializes writes through its gate.
    ///
    /// Wrapped because axum requires every handler argument to be `Send` and
    /// `Rc` is not; this mirrors the `HttpState` bridge. Sound for the same
    /// reason: the extractor mints it on shard 0's compio thread and every
    /// handler runs on that same thread, so the wrapper is never crossed.
    pub session: SendWrapper<Rc<HttpSession>>,
}

/// A JSON body with the names of its top-level members, so a create handler
/// can refuse an option sent beside `options` instead of silently dropping it.
pub struct JsonMembers<T> {
    pub value: T,
    pub members: BTreeSet<String>,
}

/// An update body. A body the update shape refuses is `InvalidCommand`, the
/// category the binary decoder gives the same patch, naming the first member
/// at fault where one is.
pub(in crate::http) struct JsonUpdate(pub OptionsUpdate);

/// A produce body. A typed user header the header codec refuses answers 400
/// with that header's `InvalidHeaderKey` or `InvalidHeaderValue`, the body
/// `SendMessages::validate` gives on the same route. Every other rejection
/// stays axum's own.
pub(in crate::http) struct JsonSendMessages(pub SendMessages);

/// Walks an update body with the member types [`OptionsUpdate`] parses and
/// records the first member that does not parse: a repeated name, a `reset`
/// that is not a list of distinct names, or another member that is not a
/// scalar or `null`.
struct RefusedMemberVisitor<'a> {
    refused: &'a mut Option<String>,
}

impl FromRequestParts<HttpState> for Authenticated {
    type Rejection = AuthError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &HttpState,
    ) -> Result<Self, Self::Rejection> {
        let credential = Credential::from_request_parts(parts, state).await?;
        // `resolve_session` is `Rc`-based and `!Send`, yet axum requires this
        // extractor future to be `Send`. `SendWrapper` bridges it: sound because
        // compio pins the future to shard 0's thread, the only thread the
        // session table ever runs on (mirrors legacy `HttpSafeShard`). It holds
        // no `RefCell` borrow across the `.await` (each such critical section is
        // synchronous), so a cooperatively-scheduled sibling task on this thread
        // never observes a borrowed session table.
        let session = SendWrapper::new(credential.session(state)).await?;
        Ok(Self {
            session: SendWrapper::new(session),
        })
    }
}

impl<T, S> FromRequest<S> for JsonMembers<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = Response;

    /// Runs axum's own `Json` extraction, so content type checks, body limits
    /// and rejections stay what every other route answers.
    async fn from_request(request: Request, state: &S) -> Result<Self, Self::Rejection> {
        let (parts, body) = request.into_parts();
        let bytes = Bytes::from_request(Request::from_parts(parts.clone(), body), state)
            .await
            .map_err(IntoResponse::into_response)?;
        let value =
            Json::<T>::from_request(Request::from_parts(parts, Body::from(bytes.clone())), state)
                .await;
        let members = Json::<BTreeMap<String, IgnoredAny>>::from_bytes(&bytes);
        erase_buffer(bytes);
        let Json(value) = value.map_err(IntoResponse::into_response)?;
        let Json(members) = members.map_err(IntoResponse::into_response)?;
        Ok(Self {
            value,
            members: members.into_keys().collect(),
        })
    }
}

impl<S> FromRequest<S> for JsonUpdate
where
    S: Send + Sync,
{
    type Rejection = WriteError;

    async fn from_request(request: Request, state: &S) -> Result<Self, Self::Rejection> {
        let (parts, body) = request.into_parts();
        let bytes = Bytes::from_request(Request::from_parts(parts.clone(), body), state)
            .await
            .map_err(|rejection| {
                if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE {
                    WriteError::PayloadTooLarge
                } else {
                    WriteError::Rejected(IggyError::InvalidCommand)
                }
            })?;
        let update = match Json::<OptionsUpdate>::from_request(
            Request::from_parts(parts, Body::from(bytes.clone())),
            state,
        )
        .await
        {
            Ok(Json(update)) => Ok(Self(update)),
            Err(_) => Err(refused_member(&bytes).map_or(
                WriteError::Rejected(IggyError::InvalidCommand),
                WriteError::MalformedMember,
            )),
        };
        erase_buffer(bytes);
        update
    }
}

impl<S> FromRequest<S> for JsonSendMessages
where
    S: Send + Sync,
{
    type Rejection = Response;

    async fn from_request(request: Request, state: &S) -> Result<Self, Self::Rejection> {
        let (parts, body) = request.into_parts();
        let bytes = Bytes::from_request(Request::from_parts(parts.clone(), body), state)
            .await
            .map_err(IntoResponse::into_response)?;
        match Json::<SendMessages>::from_request(
            Request::from_parts(parts, Body::from(bytes.clone())),
            state,
        )
        .await
        {
            Ok(Json(command)) => Ok(Self(command)),
            Err(JsonRejection::JsonDataError(rejection)) => {
                Err(SendMessages::refused_user_header(&bytes).map_or_else(
                    || rejection.into_response(),
                    |error| PartitionWriteError::Rejected(error).into_response(),
                ))
            }
            Err(rejection) => Err(rejection.into_response()),
        }
    }
}

impl<'de> Visitor<'de> for RefusedMemberVisitor<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("an update body object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Self::Value, A::Error> {
        let mut seen = BTreeSet::new();
        while let Some(key) = access.next_key::<String>()? {
            let fits = seen.insert(key.clone())
                && if key == RESET_FIELD {
                    access.next_value::<Vec<String>>().is_ok_and(|names| {
                        let mut distinct = BTreeSet::new();
                        names.into_iter().all(|name| distinct.insert(name))
                    })
                } else {
                    access.next_value::<Option<OptionInputValue>>().is_ok()
                };
            if !fits {
                *self.refused = Some(key);
                return Err(A::Error::custom("refused update member"));
            }
        }
        Ok(())
    }
}

/// A verified bearer with what its VSR session is keyed and leased by, but no
/// session yet. A partition write resolves the session only where it is
/// served ([`Self::session`]): a relayed write runs under the serving node's
/// own session, and a `Register` on the relaying node would be a metadata
/// commit spent on nothing.
pub struct Credential {
    key: String,
    pub user_id: u32,
    proof: CredentialProof,
    trusted_issuer: bool,
    expiry: u64,
}

impl Credential {
    /// Whether this node holds a live session for the credential, so serving
    /// here Registers none.
    pub(in crate::http) fn has_session(&self, state: &HttpInner) -> bool {
        state.has_live_session(&self.key)
    }

    /// The credential's VSR session, minted and Registered on first use.
    pub(in crate::http) async fn session(
        &self,
        state: &HttpInner,
    ) -> Result<Rc<HttpSession>, AuthError> {
        state
            .resolve_session(&self.key, self.user_id, self.proof, self.expiry)
            .await
            .map_err(|error| match error {
                AuthError::Unauthenticated(IggyError::Unauthenticated) if self.trusted_issuer => {
                    AuthError::SessionNotAccepted
                }
                error @ (AuthError::Unauthenticated(_)
                | AuthError::SessionNotAccepted
                | AuthError::SessionUnavailable
                | AuthError::SessionIdOwnedByAnotherUser
                | AuthError::SessionIdTaken) => error,
            })
    }
}

impl FromRequestParts<HttpState> for Credential {
    type Rejection = AuthError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &HttpState,
    ) -> Result<Self, Self::Rejection> {
        let bearer = bearer_token(&parts.headers)?;
        let verified = verified_bearer(parts, state, bearer).await?;
        Ok(Self {
            key: credential_key(
                bearer,
                verified.jwt_id.as_deref(),
                verified.user_id,
                &verified.credential,
            ),
            user_id: verified.user_id,
            proof: verified.credential,
            trusted_issuer: verified.trusted_issuer,
            expiry: verified.expiry,
        })
    }
}

/// Read-only caller identity: the account's id and what its credential proved,
/// plus the request path/query used for follower redirects. The proof prevents
/// user ID reuse, a password change or a token delete from passing a wait
/// unnoticed.
///
/// Unlike [`Authenticated`], it verifies the bearer WITHOUT minting or
/// Registering a VSR session. Reads are served from the local metadata STM and
/// never enter consensus, so a session (and the `Register` commit round-trip it
/// costs) would be dead weight. Same 401 rejection surface as [`Authenticated`]
/// (missing/invalid/expired credential), and the verify runs through the same
/// [`resolve_credential`] chokepoint, so a JWT and a PAT are honored identically.
pub struct Identity {
    pub user_id: u32,
    pub credential: CredentialProof,
    /// Original request path + query (e.g. `/streams?consistency=linearizable`),
    /// captured so a linearizable read that reaches a follower can build the
    /// `Location` for its 307 redirect to the primary. Empty only when the URI
    /// carries neither, which a routed read never is.
    pub path_and_query: String,
    /// Transport-level peer IP, from the [`ClientAddr`] connect info both
    /// serve paths install. Used only to pick the advertised address a client
    /// is told about (cluster metadata, the 307 redirect `Location`) - never
    /// for authorization. `None` (defensive; the extension is always present
    /// today) degrades to the catch-all advertised address.
    pub client_ip: Option<IpAddr>,
}

impl FromRequestParts<HttpState> for Identity {
    type Rejection = AuthError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &HttpState,
    ) -> Result<Self, Self::Rejection> {
        let bearer = bearer_token(&parts.headers)?;

        // Verify only. The JWT id and expiry `resolve_credential` also
        // returns feed the write path's session table; a read discards them -
        // its read-your-writes floor is keyed by user id, not by credential
        // (see `MetadataWatermarks`).
        let verified = verified_bearer(parts, state, bearer).await?;
        let path_and_query = parts
            .uri
            .path_and_query()
            .map_or_default(|value| value.as_str().to_owned());
        let client_ip = parts
            .extensions
            .get::<ConnectInfo<ClientAddr>>()
            .map(|ConnectInfo(address)| address.addr.ip());
        if client_ip.is_none() {
            debug!(
                path = parts.uri.path(),
                "request carries no ConnectInfo extension; advertised-address resolution degrades to the catch-all"
            );
        }
        Ok(Self {
            user_id: verified.user_id,
            credential: verified.credential,
            path_and_query,
            client_ip,
        })
    }
}

/// Extract the raw bearer token from `Authorization: Bearer <token>`, or reject
/// as `AccessTokenMissing` (the 401 both extractors share). The `?` at each call
/// site converts the `IggyError` into the extractor's `AuthError`. Takes the
/// header map (not `Parts`) so the forward middleware, which holds a full
/// `Request`, runs the identical extraction.
pub(in crate::http) fn bearer_token(headers: &HeaderMap) -> Result<&str, IggyError> {
    headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix(BEARER))
        .ok_or(IggyError::AccessTokenMissing)
}

/// The facts of `bearer`: the ones a route layer stored when it verified the
/// same bearer, so a request is verified once, or a fresh verify.
async fn verified_bearer(
    parts: &Parts,
    state: &HttpState,
    bearer: &str,
) -> Result<VerifiedBearer, AuthError> {
    if let Some(verified) = parts.extensions.get::<VerifiedBearer>() {
        return Ok(verified.clone());
    }
    // The verify is `!Send` (a trusted-issuer JWT may await a JWKS fetch), so
    // bridge it with `SendWrapper` - sound only because compio pins this
    // future to shard 0's single thread, the only thread the JWKS client ever
    // runs on (mirrors legacy `HttpSafeShard`). It holds no `RefCell` borrow
    // or `DashMap` guard across the `.await`, so a sibling task scheduled on
    // this thread meanwhile never observes a borrowed cell.
    SendWrapper::new(resolve_credential(state, bearer)).await
}

/// Map a bearer credential to its [`VerifiedBearer`] facts. Only
/// `Authenticated` builds a session key from them.
///
/// A JWT is the primary credential, keyed by its account and `jti`. A raw PAT
/// presented as the bearer is the documented fallback, keyed by the same
/// 256-bit BLAKE3 digest (`PersonalAccessToken::hash_token`) Iggy already
/// indexes PATs by, so the key is stable and collision-free while the raw
/// secret never enters the table. The JWT verify is `async` and `!Send` (a
/// trusted-issuer token may fetch the issuer's JWKS on a cache miss), so both
/// call sites drive it inside a `SendWrapper`; the PAT check is local and
/// synchronous. Also the forward middleware's verify-only gate: a follower
/// proves the bearer before relaying a request, without minting a session.
///
/// The proof names the account behind the credential, because a deleted
/// user's id goes to the next user created. A self-issued JWT must name the
/// account that holds its id now at the revision it was issued at, and a
/// trusted-issuer JWT resolves the username its issuer config names. A
/// self-issued JWT from a node ahead of this one is refused as retryable.
pub(in crate::http) async fn resolve_credential(
    state: &HttpState,
    bearer: &str,
) -> Result<VerifiedBearer, AuthError> {
    let started_at_op = state.shard.plane.metadata().applied_frontier().get();
    if let Ok(token) = state.jwt.decode(bearer).await {
        let trusted_issuer = matches!(token.subject, TokenSubject::TrustedIssuer(_));
        let (user_id, credential) = match token.subject {
            TokenSubject::Account {
                user_id,
                credential,
                cluster_uid,
                sso: _,
            } => {
                if state.lags_behind(user_id, &credential, cluster_uid)? {
                    return Err(AuthError::SessionNotAccepted);
                }
                let _: u64 = ensure_active_user(&state.shard, user_id, &credential)?;
                (user_id, credential)
            }
            TokenSubject::TrustedIssuer(issuer) => {
                state.trusted_issuer_user(&issuer, started_at_op)?
            }
        };
        return Ok(VerifiedBearer {
            jwt_id: Some(token.jti),
            trusted_issuer,
            user_id,
            credential,
            expiry: token.exp.saturating_mul(1_000_000),
        });
    }

    let (user_id, credential, expiry) = verify_pat_credentials_with_expiry(&state.shard, bearer)
        .map_err(|_| IggyError::Unauthenticated)?;
    Ok(VerifiedBearer {
        jwt_id: None,
        trusted_issuer: false,
        user_id,
        credential,
        expiry,
    })
}

/// Table key of a credential [`resolve_credential`] resolved: the account and
/// `jti` of a JWT, or the PAT's hash, so the raw secret never becomes a key.
pub(in crate::http) fn credential_key(
    bearer: &str,
    jwt_id: Option<&str>,
    user_id: u32,
    credential: &CredentialProof,
) -> String {
    // External issuers choose their own jti, and their configured username
    // can resolve to another account later. Scope the key to this account.
    jwt_id.map_or_else(
        || {
            format!(
                "{PAT_KEY_PREFIX}{}",
                PersonalAccessToken::hash_token(bearer)
            )
        },
        |jwt_id| {
            format!(
                "{JWT_KEY_PREFIX}{user_id}:{}:{}:{}:{jwt_id}",
                credential.user_created_at, credential.access_revision, credential.token_id
            )
        },
    )
}

/// The member [`RefusedMemberVisitor`] finds in `bytes`, `None` for a body that
/// is not a JSON object or has no member at fault.
fn refused_member(bytes: &[u8]) -> Option<String> {
    let mut refused = None;
    let walked =
        serde_json::Deserializer::from_slice(bytes).deserialize_map(RefusedMemberVisitor {
            refused: &mut refused,
        });
    match walked {
        Ok(()) => None,
        Err(_) => refused,
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use super::*;
    use crate::http::reads::tests::read_state;
    use axum::http::Request;

    const LAYER_USER_ID: u32 = 7;

    #[compio::test]
    async fn given_refused_account_proof_when_registering_should_allow_a_trusted_issuer_to_retry() {
        let state = read_state();
        for trusted_issuer in [false, true] {
            let credential = Credential {
                key: "test".to_owned(),
                user_id: LAYER_USER_ID,
                proof: CredentialProof::account(1, 1),
                trusted_issuer,
                expiry: u64::MAX,
            };
            let result = credential.session(&state).await;
            if trusted_issuer {
                assert!(matches!(result, Err(AuthError::SessionNotAccepted)));
            } else {
                assert!(matches!(
                    result,
                    Err(AuthError::Unauthenticated(IggyError::Unauthenticated))
                ));
            }
        }
    }

    /// The partition route layer verifies the bearer before its handler runs,
    /// so the extractor behind it reuses that proof. A bearer that would not
    /// verify shows the extractor did not verify it again.
    #[compio::test]
    async fn given_a_bearer_the_route_layer_verified_when_extracting_should_not_verify_it_again() {
        let state = read_state();
        let verified = VerifiedBearer {
            jwt_id: Some("layer-jti".to_owned()),
            trusted_issuer: false,
            user_id: LAYER_USER_ID,
            credential: CredentialProof::account(1, 1),
            expiry: u64::MAX,
        };

        let mut parts = unverifiable_bearer_parts();
        parts.extensions.insert(verified.clone());
        let credential = Credential::from_request_parts(&mut parts, &state)
            .await
            .unwrap_or_else(|_| panic!("a verified bearer must not be verified again"));
        assert_eq!(credential.user_id, LAYER_USER_ID);
        assert_eq!(
            credential.key,
            credential_key(
                "not-a-token",
                verified.jwt_id.as_deref(),
                LAYER_USER_ID,
                &verified.credential
            )
        );
        let identity = Identity::from_request_parts(&mut parts, &state)
            .await
            .unwrap_or_else(|_| panic!("a verified bearer must not be verified again"));
        assert_eq!(identity.user_id, LAYER_USER_ID);

        let mut unverified = unverifiable_bearer_parts();
        assert!(
            Credential::from_request_parts(&mut unverified, &state)
                .await
                .is_err(),
            "without a layer the extractor still verifies the bearer"
        );
    }

    /// An update body past the body limit answers 413 `payload_too_large`,
    /// as a forwarding node does, and a malformed one still answers 400.
    #[compio::test]
    async fn given_an_oversized_update_body_when_extracting_should_answer_413() {
        // axum's default limit applies when no `DefaultBodyLimit` layer is set.
        const DEFAULT_BODY_LIMIT: usize = 2 * 1024 * 1024;
        let mut answers = Vec::new();
        for body in [vec![b' '; DEFAULT_BODY_LIMIT + 1], b"{".to_vec()] {
            let request = Request::builder()
                .method("PUT")
                .uri("/streams/1")
                .header("content-type", "application/json")
                .body(Body::from(body))
                .expect("request");
            let Err(rejection) = JsonUpdate::from_request(request, &()).await else {
                panic!("the body must be refused");
            };
            let response = rejection.into_response();
            let status = response.status();
            let error = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("error body");
            let code = serde_json::from_slice::<serde_json::Value>(&error)
                .expect("a JSON error body")["code"]
                .as_str()
                .map(str::to_owned);
            answers.push((status, code));
        }
        assert_eq!(
            answers,
            [
                (
                    StatusCode::PAYLOAD_TOO_LARGE,
                    Some("payload_too_large".to_owned())
                ),
                (StatusCode::BAD_REQUEST, Some("invalid_command".to_owned())),
            ]
        );
    }

    #[test]
    fn given_update_bodies_when_finding_refused_member_should_name_the_first_misfit() {
        let cases = [
            (r#"{"name":"orders","reset":["message_expiry"]}"#, None),
            (r#"{"name":"orders","message_expiry":null}"#, None),
            (r#"{"name":["orders"]}"#, Some("name")),
            (
                r#"{"name":"a","message_expiry":{"value":"1 day"}}"#,
                Some("message_expiry"),
            ),
            (r#"{"reset":null}"#, Some("reset")),
            (
                r#"{"message_expiry":1.5,"name":"a","name":"b"}"#,
                Some("message_expiry"),
            ),
            (r#"{"name":"a","name":"b"}"#, Some("name")),
            (
                r#"{"reset":["message_expiry","message_expiry"]}"#,
                Some("reset"),
            ),
            (r#"["name"]"#, None),
            (r#"{"name":"a""#, None),
        ];
        for (body, expected) in cases {
            assert_eq!(
                refused_member(body.as_bytes()).as_deref(),
                expected,
                "{body}"
            );
        }
    }

    fn unverifiable_bearer_parts() -> Parts {
        Request::builder()
            .uri("/streams/1/topics/1/messages")
            .header(AUTHORIZATION, "Bearer not-a-token")
            .body(())
            .expect("request builds")
            .into_parts()
            .0
    }
}
