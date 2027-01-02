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

//! One sign-in: the random values that tie its steps together, and the reasons
//! to refuse it.

use std::fmt;
use std::str::FromStr;

use server_common::crypto;
use thiserror::Error;

/// Length of the state, the nonce and the PKCE verifier. 43 alphanumeric
/// characters hold 256 random bits and are the shortest verifier that RFC
/// 7636 allows.
const RANDOM_LEN: usize = 43;

const SESSION_ID_LEN: usize = 16;

/// The values that tie a callback to the browser that started the sign-in.
pub(super) struct LoginAttempt {
    pub state: String,
    pub nonce: String,
    pub verifier: String,
}

/// Names the cookie of a finished sign-in in the redirect to the UI. It is no
/// secret: it only has to differ between the sign-ins of one browser.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SessionId(String);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("not the ID of a finished sign-in")]
pub(super) struct InvalidSessionId;

/// Why a sign-in failed. The UI gets the code, and the log has the details.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub(super) enum SignInError {
    #[error("the sign-in expired or was started in another browser")]
    LoginExpired,
    #[error("the user or a policy of the provider denied the sign-in")]
    ProviderDenied,
    #[error("the provider cannot be reached or is not usable")]
    ProviderUnavailable,
    #[error("the provider refused the request")]
    ProviderRejected,
    #[error("the ID token is not valid")]
    InvalidIdToken,
    #[error("a required claim is missing or has another value")]
    ClaimNotAllowed,
    #[error("the provider did not verify the email address")]
    EmailNotVerified,
    #[error("the username claim is missing")]
    UsernameMissing,
    #[error("the username claim is shorter or longer than an iggy username can be")]
    UsernameLength,
    #[error("no iggy user may sign in with this identity")]
    UserNotAllowed,
    #[error("this node cannot sign users in right now")]
    ServerUnavailable,
}

impl LoginAttempt {
    pub fn random() -> Self {
        Self {
            state: random(RANDOM_LEN),
            nonce: random(RANDOM_LEN),
            verifier: random(RANDOM_LEN),
        }
    }

    /// The value of the login cookie, whose name holds the state.
    pub fn to_cookie(&self) -> String {
        format!("{}.{}", self.nonce, self.verifier)
    }

    /// The attempt that [`Self::to_cookie`] wrote to the cookie for `state`.
    pub fn from_cookie(state: &str, value: &str) -> Option<Self> {
        let part = |part: &str| is_random(part, RANDOM_LEN).then(|| part.to_owned());
        let (nonce, verifier) = value.split_once('.')?;
        Some(Self {
            state: part(state)?,
            nonce: part(nonce)?,
            verifier: part(verifier)?,
        })
    }
}

impl SessionId {
    pub fn random() -> Self {
        Self(random(SESSION_ID_LEN))
    }
}

impl fmt::Display for SessionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for SessionId {
    type Err = InvalidSessionId;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        is_random(text, SESSION_ID_LEN)
            .then(|| Self(text.to_owned()))
            .ok_or(InvalidSessionId)
    }
}

impl SignInError {
    /// Stable: the web UI maps each code to a message.
    pub const fn code(self) -> &'static str {
        match self {
            Self::LoginExpired => "login_expired",
            Self::ProviderDenied => "provider_denied",
            Self::ProviderUnavailable => "provider_unavailable",
            Self::ProviderRejected => "provider_rejected",
            Self::InvalidIdToken => "invalid_id_token",
            Self::ClaimNotAllowed => "claim_not_allowed",
            Self::EmailNotVerified => "email_not_verified",
            Self::UsernameMissing => "username_missing",
            Self::UsernameLength => "username_length",
            Self::UserNotAllowed => "user_not_allowed",
            Self::ServerUnavailable => "server_unavailable",
        }
    }
}

fn random(length: usize) -> String {
    crypto::generate_secret(length..length + 1)
}

/// Whether [`random`] can have made `text`.
fn is_random(text: &str, length: usize) -> bool {
    text.len() == length && text.bytes().all(|byte| byte.is_ascii_alphanumeric())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_random_attempt_when_read_from_its_cookie_should_be_the_same() {
        let attempt = LoginAttempt::random();
        assert_ne!(attempt.state, attempt.nonce);
        assert_ne!(attempt.nonce, attempt.verifier);
        let read = LoginAttempt::from_cookie(&attempt.state, &attempt.to_cookie())
            .expect("a cookie it wrote");
        assert_eq!(read.state, attempt.state);
        assert_eq!(read.nonce, attempt.nonce);
        assert_eq!(read.verifier, attempt.verifier);
    }

    #[test]
    fn given_session_id_when_parsing_should_only_take_one_that_it_can_make() {
        let id = SessionId::random();
        assert_ne!(id, SessionId::random());
        assert_eq!(id.to_string().parse(), Ok(id));
        // It comes from the query and ends up in a `Set-Cookie` header.
        for text in ["", "a", "aaaaaaaaaaaaaaa;", "aaaaaaaaaaaaaaaaa"] {
            assert_eq!(text.parse::<SessionId>(), Err(InvalidSessionId), "{text:?}");
        }
    }

    #[test]
    fn given_malformed_login_cookie_when_reading_should_refuse() {
        let part = "a".repeat(RANDOM_LEN);
        let whole = format!("{part}.{part}");
        assert!(LoginAttempt::from_cookie(&part, &whole).is_some());
        for value in [
            String::new(),
            ".".to_owned(),
            part.clone(),
            format!("{part}.{part}.{part}"),
            format!("{part}.{}", &part[1..]),
            format!("{part}.{}-", &part[1..]),
        ] {
            assert!(
                LoginAttempt::from_cookie(&part, &value).is_none(),
                "{value:?}"
            );
        }
        // The state comes from the query and ends up in a `Set-Cookie` header.
        for state in ["", &part[1..], &format!("{};", &part[1..])] {
            assert!(
                LoginAttempt::from_cookie(state, &whole).is_none(),
                "{state:?}"
            );
        }
    }
}
