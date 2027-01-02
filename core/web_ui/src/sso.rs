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

//! Single sign-on as the UI sees it: what the server says about the provider,
//! and why the server refused a sign-in.

use std::convert::Infallible;
use std::fmt;
use std::str::FromStr;

use serde::Deserialize;

/// The `oidc` member of `config.json`. A `null` or a file without it, such as
/// the one of the standalone image, means that the server offers none.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct SingleSignOn {
    /// Name of the provider on the button.
    pub display_name: String,
    /// Absolute, because the sign-in must start at the server's public URL.
    pub login_url: String,
}

/// Why a single sign-on failed, as the `error` parameter of the sign-in page.
/// The server sends the codes of `SignInError::code`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SsoError {
    LoginExpired,
    ProviderDenied,
    ProviderUnavailable,
    ProviderRejected,
    InvalidIdToken,
    ClaimNotAllowed,
    EmailNotVerified,
    UsernameMissing,
    UsernameLength,
    UserNotAllowed,
    ServerUnavailable,
    /// A code that this version does not know. The parameter is text that
    /// anybody can put in a link, so it is never shown.
    #[default]
    Unknown,
}

impl SsoError {
    const ALL: [Self; 12] = [
        Self::LoginExpired,
        Self::ProviderDenied,
        Self::ProviderUnavailable,
        Self::ProviderRejected,
        Self::InvalidIdToken,
        Self::ClaimNotAllowed,
        Self::EmailNotVerified,
        Self::UsernameMissing,
        Self::UsernameLength,
        Self::UserNotAllowed,
        Self::ServerUnavailable,
        Self::Unknown,
    ];

    const fn code(self) -> &'static str {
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
            Self::Unknown => "unknown",
        }
    }

    /// What the user can do about it. The details are in the server log.
    pub const fn message(self) -> &'static str {
        match self {
            Self::LoginExpired => "Your sign-in expired. Try again.",
            Self::ProviderDenied => "The sign-in was cancelled or denied.",
            Self::ProviderUnavailable => {
                "The sign-in provider is not available right now. Try again later."
            }
            Self::ProviderRejected | Self::InvalidIdToken => {
                "Single sign-on did not work. Ask your administrator to check the server log."
            }
            Self::ClaimNotAllowed => "Your account is not allowed to sign in here.",
            Self::EmailNotVerified => "Your email address is not verified at the sign-in provider.",
            Self::UsernameMissing => {
                "Your account cannot be matched to an Iggy user. Ask your administrator for help."
            }
            Self::UsernameLength => {
                "Your account name cannot be an Iggy username, which must contain 3 to 50 bytes. \
                 Ask your administrator for help."
            }
            Self::UserNotAllowed => {
                "Your account has no Iggy user that can use single sign-on. Ask your administrator \
                 for help."
            }
            Self::ServerUnavailable => "The server cannot sign you in right now. Try again.",
            Self::Unknown => "Single sign-on failed. Try again.",
        }
    }
}

impl fmt::Display for SsoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code())
    }
}

impl FromStr for SsoError {
    type Err = Infallible;

    fn from_str(code: &str) -> Result<Self, Self::Err> {
        Ok(Self::ALL
            .into_iter()
            .find(|error| error.code() == code)
            .unwrap_or_default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SERVER_ERRORS: &str = include_str!("../../server/src/http/oidc/attempt.rs");

    /// The codes of `SignInError::code`, read from the source of the server.
    fn server_codes() -> Vec<&'static str> {
        SERVER_ERRORS
            .lines()
            .filter_map(|line| line.trim().strip_prefix("Self::")?.split_once(" => \""))
            .filter_map(|(_, code)| code.strip_suffix("\","))
            .collect()
    }

    #[test]
    fn given_every_code_of_the_server_when_parsing_should_know_it() {
        let codes = server_codes();
        assert_eq!(codes.len(), SsoError::ALL.len() - 1, "{codes:?}");
        for code in codes {
            let error: SsoError = code.parse().unwrap();
            assert_ne!(error, SsoError::Unknown, "{code}");
            assert_eq!(error.to_string(), code);
        }
    }

    #[test]
    fn given_other_text_when_parsing_should_not_keep_it() {
        for text in ["", "LOGIN_EXPIRED", "<script>alert(1)</script>"] {
            assert_eq!(text.parse(), Ok(SsoError::Unknown));
        }
    }
}
