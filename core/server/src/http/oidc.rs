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

//! Single sign-on of the embedded web UI through an OIDC provider:
//! the authorization code flow with PKCE, run by the server so the client
//! secret never reaches a browser.
//!
//! 1. [`start_login`] stores a [`LoginAttempt`] in a cookie of its own and
//!    redirects to the provider.
//! 2. [`finish_login`] takes the code, verifies the user and stores an Iggy
//!    token in a second cookie, which also belongs to this sign-in alone.
//! 3. [`take_session`] hands that token to the UI, so it never appears in a
//!    URL. The URL only holds the ID that names the cookie.
//!
//! All state between the steps is in the cookies, so any node of a cluster
//! that shares a JWT key can serve any step.

mod attempt;
mod claims;
pub(in crate::http) mod login;
mod provider;

use std::cell::Cell;
use std::sync::Arc;

use axum::extract::rejection::QueryRejection;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{AppendHeaders, IntoResponse, Response};
use axum::{Extension, Json};
use consensus::MetadataHandle;
use iggy_common::{IdentityInfo, IggyError, TokenInfo};
use metadata::impls::metadata::StreamsFrontend;
use secrecy::SecretString;
use send_wrapper::SendWrapper;
use serde::Deserialize;
use tracing::{debug, info, warn};

use self::attempt::{LoginAttempt, SessionId, SignInError};
use self::login::{OidcLogin, StepCookie};
use self::provider::known_error_code;
use crate::external_auth::{AccountRejection, WarnThrottle, resolve_username, warn_due};
use crate::http::error::ErrorResponse;
use crate::http::jwt::SsoTokenError;
use crate::http::reads::await_recovery_barrier;
use crate::http::state::{HttpInner, HttpState};
use crate::http::{UI_SIGN_IN_PATH, UI_SSO_PATH};
use crate::store_identity::own_cluster_uid;

thread_local! {
    // Anyone can invent a cookie with a matching state, so these warnings are
    // limited like the refusals in `external_auth`.
    static PROVIDER_ERROR_WARN: Cell<WarnThrottle> = const { Cell::new(WarnThrottle::new()) };
    static OVERLOADED_WARN: Cell<WarnThrottle> = const { Cell::new(WarnThrottle::new()) };
    static SESSION_REFUSED_WARN: Cell<WarnThrottle> = const { Cell::new(WarnThrottle::new()) };
}

/// The query of the callback. Every member is text from outside.
#[derive(Deserialize)]
pub(in crate::http) struct CallbackQuery {
    state: Option<String>,
    code: Option<SecretString>,
    error: Option<String>,
}

/// The query of the session request.
#[derive(Deserialize)]
pub(in crate::http) struct SessionQuery {
    attempt: String,
}

/// `GET /auth/login`: send the browser to the provider.
pub(in crate::http) async fn start_login(Extension(oidc): Extension<Arc<OidcLogin>>) -> Response {
    let attempt = LoginAttempt::random();
    // The provider client is `!Send`. Bridged like every other shard-0 path.
    match SendWrapper::new(oidc.provider.authorization_url(&attempt)).await {
        Ok(url) => see_other(
            &url,
            [oidc.set_cookie(StepCookie::Login(&attempt.state), &attempt.to_cookie())],
        ),
        Err(error) => sign_in_failed(error, []),
    }
}

/// `GET /auth/callback`: the provider sends the browser back here. Always
/// answers with a redirect to the UI, because the browser shows the response.
pub(in crate::http) async fn finish_login(
    State(state): State<HttpState>,
    Extension(oidc): Extension<Arc<OidcLogin>>,
    headers: HeaderMap,
    query: Result<Query<CallbackQuery>, QueryRejection>,
) -> Response {
    // Checked before anything else, so nobody can make a browser finish a
    // sign-in that it did not start.
    let started = query.ok().and_then(|Query(callback)| {
        let attempt = oidc.login_attempt(&headers, callback.state.as_deref()?)?;
        Some((attempt, callback))
    });
    let Some((attempt, callback)) = started else {
        return sign_in_failed(SignInError::LoginExpired, []);
    };
    let used_attempt = oidc.clear_cookie(StepCookie::Login(&attempt.state));
    match SendWrapper::new(sign_in(&oidc, &state, &attempt, callback)).await {
        Ok(token) => {
            let session_id = SessionId::random();
            see_other(
                &format!("{UI_SSO_PATH}?attempt={session_id}"),
                [
                    used_attempt,
                    oidc.set_cookie(StepCookie::Session(&session_id), &token),
                ],
            )
        }
        Err(error) => sign_in_failed(error, [used_attempt]),
    }
}

/// `POST /auth/session`: give the UI the token of the sign-in that `attempt`
/// names, in the shape of `POST /users/login`, and clear its cookie.
/// Answers 401 without one, which is not logged, because anyone can ask.
pub(in crate::http) async fn take_session(
    State(state): State<HttpState>,
    Extension(oidc): Extension<Arc<OidcLogin>>,
    headers: HeaderMap,
    query: Result<Query<SessionQuery>, QueryRejection>,
) -> Response {
    // SameSite keeps the cookie off cross-site requests, but not off those of
    // a sibling subdomain.
    if headers
        .get(header::ORIGIN)
        .is_some_and(|origin| origin.as_bytes() != oidc.origin.as_bytes())
    {
        debug!("refusing a single sign-on session to another origin");
        return refusal(StatusCode::FORBIDDEN, &IggyError::Unauthorized);
    }
    let session_id = query
        .ok()
        .and_then(|Query(session)| session.attempt.parse::<SessionId>().ok());
    let Some((session_id, token)) = session_id.and_then(|session_id| {
        let token = oidc.cookie(&headers, StepCookie::Session(&session_id))?;
        Some((session_id, token))
    }) else {
        return refusal(StatusCode::UNAUTHORIZED, &IggyError::Unauthenticated);
    };
    let used_session = oidc.clear_cookie(StepCookie::Session(&session_id));
    let response = match state.jwt.decode_sso(token) {
        Ok((user_id, expiry)) => Json(IdentityInfo {
            user_id,
            access_token: Some(TokenInfo {
                token: token.to_owned(),
                expiry,
            }),
        })
        .into_response(),
        Err(error) => {
            log_refused_session(&error);
            refusal(StatusCode::UNAUTHORIZED, &IggyError::Unauthenticated)
        }
    };
    (
        [
            (header::SET_COOKIE, used_session.as_str()),
            (header::CACHE_CONTROL, "no-store"),
        ],
        response,
    )
        .into_response()
}

/// The node that issued the token logged a success, so without this line
/// nothing shows that another node of the cluster cannot verify it.
fn log_refused_session(error: &SsoTokenError) {
    const REASON: &str = "single sign-on: the token of a finished sign-in does not verify, \
                          compare the JWT keys and the clocks of the nodes";
    if let Some(suppressed) = warn_due(&SESSION_REFUSED_WARN) {
        warn!(%error, suppressed, "{REASON}");
    } else {
        debug!(%error, "{REASON}");
    }
}

/// Verify the callback of `attempt` and return an Iggy token for its user.
async fn sign_in(
    oidc: &OidcLogin,
    state: &HttpInner,
    attempt: &LoginAttempt,
    query: CallbackQuery,
) -> Result<String, SignInError> {
    let code = match (query.error, query.code) {
        (None, Some(code)) => code,
        (error, _) => return Err(provider_error(error.as_deref())),
    };

    let _slot = oidc.callbacks.try_acquire().map_err(|_| {
        if let Some(suppressed) = warn_due(&OVERLOADED_WARN) {
            warn!(
                suppressed,
                "single sign-on refused: too many sign-ins wait for the provider"
            );
        }
        SignInError::ServerUnavailable
    })?;
    await_recovery_barrier(&state.shard)
        .await
        .map_err(|_| SignInError::ServerUnavailable)?;
    // Read before the provider is asked, so an account whose credentials
    // change in the meantime is refused.
    let started_at_op = state.shard.plane.metadata().applied_frontier().get();
    let claims = oidc.provider.claims(&code, attempt, &oidc.policy).await?;
    let username = oidc.policy.username(&claims)?;
    issue_token(state, username, started_at_op)
}

/// Why the provider sent the browser back without a code. A redirect cannot
/// carry a status, so RFC 6749 has codes for what would be a 500 or a 503.
fn provider_error(error: Option<&str>) -> SignInError {
    let error = error.map_or("none", known_error_code);
    if let Some(suppressed) = warn_due(&PROVIDER_ERROR_WARN) {
        warn!(
            error,
            suppressed, "single sign-on: the provider sent no code"
        );
    } else {
        debug!(error, "single sign-on: the provider sent no code");
    }
    match error {
        "access_denied" => SignInError::ProviderDenied,
        "server_error" | "temporarily_unavailable" => SignInError::ProviderUnavailable,
        _ => SignInError::ProviderRejected,
    }
}

/// Issue a token for the active, non-root user named `username` in the
/// metadata this node has applied.
fn issue_token(
    state: &HttpInner,
    username: &str,
    started_at_op: u64,
) -> Result<String, SignInError> {
    let (user_id, credential) = state.shard.plane.metadata().mux_stm.users().read(|users| {
        // A node that has applied nothing yet cannot tell an unknown user.
        if users.items.is_empty() {
            return Err(SignInError::ServerUnavailable);
        }
        resolve_username(users, username, started_at_op).map_err(|reason| match reason {
            AccountRejection::CredentialChanged => SignInError::ServerUnavailable,
            AccountRejection::NotFound
            | AccountRejection::Root
            | AccountRejection::Inactive
            | AccountRejection::CriticalOptions => SignInError::UserNotAllowed,
        })
    })?;
    // The credential was read from the live account in this poll, so it needs
    // no second check.
    let token = own_cluster_uid(&state.shard)
        .ok_or(IggyError::TransientNotAccepted)
        .and_then(|cluster_uid| state.jwt.generate_sso(user_id, credential, cluster_uid))
        .map_err(|error| {
            warn!(%error, user_id, "single sign-on: cannot issue a token");
            SignInError::ServerUnavailable
        })?;
    info!(user_id, "single sign-on succeeded");
    Ok(token.access_token)
}

fn sign_in_failed<const N: usize>(error: SignInError, cookies: [String; N]) -> Response {
    debug!(code = error.code(), %error, "single sign-on failed");
    see_other(
        &format!("{UI_SIGN_IN_PATH}?error={}", error.code()),
        cookies,
    )
}

/// The URL of the callback holds the code, so neither a cache nor a `Referer`
/// header may keep it.
fn see_other<const N: usize>(location: &str, cookies: [String; N]) -> Response {
    (
        StatusCode::SEE_OTHER,
        [
            (header::LOCATION, location),
            (header::CACHE_CONTROL, "no-store"),
            (header::REFERRER_POLICY, "no-referrer"),
        ],
        AppendHeaders(cookies.map(|cookie| (header::SET_COOKIE, cookie))),
    )
        .into_response()
}

fn refusal(status: StatusCode, error: &IggyError) -> Response {
    (
        status,
        [(header::CACHE_CONTROL, "no-store")],
        Json(ErrorResponse::from_error(error)),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_redirect_when_answering_should_keep_the_code_out_of_caches_and_the_referrer() {
        let response = see_other(UI_SSO_PATH, ["a=1".to_owned(), "b=2".to_owned()]);
        assert_eq!(response.status(), StatusCode::SEE_OTHER);
        assert_eq!(response.headers()[header::LOCATION], UI_SSO_PATH);
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        assert_eq!(response.headers()[header::REFERRER_POLICY], "no-referrer");
        assert_eq!(
            response
                .headers()
                .get_all(header::SET_COOKIE)
                .iter()
                .count(),
            2
        );
    }
}
