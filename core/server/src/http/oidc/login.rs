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

//! The configured single sign-on, apart from the HTTP state, and the cookies
//! that carry it from one step to the next.

use axum::http::{HeaderMap, header};
use configs::http::HttpConfig;
use tokio::sync::Semaphore;
use tracing::{info, warn};

use super::attempt::{LoginAttempt, SessionId};
use super::claims::ClaimPolicy;
use super::provider::Provider;
use crate::external_auth::get_http_client;
use crate::http::{OIDC_CALLBACK_PATH, OIDC_LOGIN_PATH, OIDC_SESSION_PATH};
use crate::server_error::ServerError;

/// Time to sign in at the provider, which can include a second factor.
const LOGIN_COOKIE_MAX_AGE_SECS: u32 = 600;
/// Time for the UI to load and collect its token.
const SESSION_COOKIE_MAX_AGE_SECS: u32 = 60;

/// Sign-ins that may wait for the provider at once. A callback needs no
/// credentials, so without a cap a flood of them would become as many
/// requests to the provider.
const MAX_CONCURRENT_CALLBACKS: usize = 64;

/// Single sign-on as `[http.oidc]` configures it.
pub(in crate::http) struct OidcLogin {
    #[cfg_attr(
        not(feature = "iggy-web"),
        expect(dead_code, reason = "only the embedded UI reads it")
    )]
    pub(in crate::http) display_name: String,
    /// Absolute, because the login cookie only returns to the callback when the
    /// sign-in starts at `public_url`.
    #[cfg_attr(
        not(feature = "iggy-web"),
        expect(dead_code, reason = "only the embedded UI reads it")
    )]
    pub(in crate::http) login_url: String,
    pub(super) origin: String,
    secure_cookies: bool,
    pub(super) provider: Provider,
    pub(super) policy: ClaimPolicy,
    pub(super) callbacks: Semaphore,
}

/// The cookies that carry a sign-in from one step to the next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StepCookie<'a> {
    /// Holds the [`LoginAttempt`] with this state until the callback. Each
    /// attempt has a cookie of its own, so sign-ins in several tabs do not
    /// replace or clear those of the others.
    Login(&'a str),
    /// Holds the Iggy token of one finished sign-in until the UI collects it.
    /// Each has a cookie of its own for the same reason.
    Session(&'a SessionId),
}

impl OidcLogin {
    /// `None` when `[http.oidc]` is disabled. The provider is not called, so
    /// an outage of it cannot stop the server from starting.
    ///
    /// # Errors
    ///
    /// Returns [`ServerError::OidcSetup`] when this build has no web UI or the
    /// host cannot make HTTPS requests.
    pub fn build(http: &HttpConfig) -> Result<Option<Self>, ServerError> {
        let config = &http.oidc;
        if !config.enabled {
            return Ok(None);
        }
        let setup_error = |reason: &str| ServerError::OidcSetup {
            reason: reason.to_owned(),
        };
        if cfg!(not(feature = "iggy-web")) {
            return Err(setup_error("the server was built without 'iggy-web'"));
        }
        let _: cyper::Client = get_http_client().map_err(|reason| setup_error(&reason))?;
        let origin = config
            .public_origin()
            .ok_or_else(|| setup_error("http.oidc.public_url is not a URL"))?;
        for (key, url) in [("issuer", &config.issuer), ("public_url", &origin)] {
            if url.starts_with("http://") {
                warn!(
                    key,
                    url,
                    "http.oidc uses plain HTTP: sign-in codes and tokens are sent in cleartext"
                );
            }
        }
        info!(
            issuer = config.issuer,
            origin, "single sign-on enabled for the web UI"
        );
        Ok(Some(Self {
            display_name: config.display_name.clone(),
            login_url: format!("{origin}{OIDC_LOGIN_PATH}"),
            secure_cookies: origin.starts_with("https://"),
            provider: Provider::new(http, format!("{origin}{OIDC_CALLBACK_PATH}")),
            policy: ClaimPolicy::new(config),
            callbacks: Semaphore::new(MAX_CONCURRENT_CALLBACKS),
            origin,
        }))
    }

    /// The `Set-Cookie` value that stores `value`.
    pub(super) fn set_cookie(&self, cookie: StepCookie<'_>, value: &str) -> String {
        self.set_cookie_for(cookie, value, cookie.max_age_secs())
    }

    /// The `Set-Cookie` value that removes the cookie.
    pub(super) fn clear_cookie(&self, cookie: StepCookie<'_>) -> String {
        self.set_cookie_for(cookie, "", 0)
    }

    /// The attempt that this browser started with `state`, `None` when it
    /// started none or its cookie expired.
    pub(super) fn login_attempt(&self, headers: &HeaderMap, state: &str) -> Option<LoginAttempt> {
        let value = self.cookie(headers, StepCookie::Login(state))?;
        LoginAttempt::from_cookie(state, value)
    }

    /// The value of a cookie that the browser sent.
    pub(super) fn cookie<'a>(
        &self,
        headers: &'a HeaderMap,
        cookie: StepCookie<'_>,
    ) -> Option<&'a str> {
        let name = self.cookie_name(cookie);
        headers
            .get_all(header::COOKIE)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .flat_map(|value| value.split(';'))
            .filter_map(|pair| pair.trim().split_once('='))
            .find_map(|(key, value)| (key == name).then_some(value))
    }

    /// Browsers take a `__Host-` cookie only from the host itself. Without the
    /// prefix, a page on a sibling subdomain could plant a cookie and make a
    /// browser finish a sign-in that somebody else started. They also require
    /// `Secure`, so plain HTTP does without it.
    fn cookie_name(&self, cookie: StepCookie<'_>) -> String {
        let prefix = if self.secure_cookies { "__Host-" } else { "" };
        match cookie {
            StepCookie::Login(state) => format!("{prefix}iggy_oidc_login_{state}"),
            StepCookie::Session(id) => format!("{prefix}iggy_oidc_session_{id}"),
        }
    }

    fn set_cookie_for(&self, cookie: StepCookie<'_>, value: &str, max_age_secs: u32) -> String {
        let name = self.cookie_name(cookie);
        // `__Host-` allows no other path.
        let (path, secure) = if self.secure_cookies {
            ("/", "; Secure")
        } else {
            (cookie.route(), "")
        };
        let same_site = cookie.same_site();
        format!(
            "{name}={value}; Path={path}; Max-Age={max_age_secs}; HttpOnly; SameSite={same_site}{secure}"
        )
    }
}

impl StepCookie<'_> {
    /// The only route that reads the cookie.
    const fn route(self) -> &'static str {
        match self {
            Self::Login(_) => OIDC_CALLBACK_PATH,
            Self::Session(_) => OIDC_SESSION_PATH,
        }
    }

    /// The login cookie must come along when the provider redirects the
    /// browser back. The session cookie only goes with requests of this site.
    const fn same_site(self) -> &'static str {
        match self {
            Self::Login(_) => "Lax",
            Self::Session(_) => "Strict",
        }
    }

    const fn max_age_secs(self) -> u32 {
        match self {
            Self::Login(_) => LOGIN_COOKIE_MAX_AGE_SECS,
            Self::Session(_) => SESSION_COOKIE_MAX_AGE_SECS,
        }
    }
}

#[cfg(test)]
pub(in crate::http) mod tests {
    use super::*;
    use configs::http::HttpOidcConfig;
    use message_bus::transports::tls::install_default_crypto_provider;

    fn enabled_at(public_url: &str) -> HttpConfig {
        install_default_crypto_provider();
        HttpConfig {
            oidc: HttpOidcConfig {
                enabled: true,
                display_name: "Example".to_owned(),
                issuer: "https://idp.example.com".to_owned(),
                client_id: "iggy".to_owned(),
                public_url: public_url.to_owned(),
                ..HttpOidcConfig::default()
            },
            ..HttpConfig::default()
        }
    }

    #[test]
    fn given_disabled_section_when_building_should_serve_no_single_sign_on() {
        assert!(
            OidcLogin::build(&HttpConfig::default())
                .expect("the default builds")
                .is_none()
        );
    }

    #[cfg(not(feature = "iggy-web"))]
    #[test]
    fn given_build_without_web_ui_when_building_should_refuse_an_enabled_section() {
        let refused = OidcLogin::build(&enabled_at("https://iggy.example.com"));
        assert!(matches!(
            refused,
            Err(ServerError::OidcSetup { reason }) if reason.contains("iggy-web")
        ));
    }

    /// An enabled section only builds together with the web UI.
    #[cfg(feature = "iggy-web")]
    pub(in crate::http) mod with_web_ui {
        use super::*;
        use axum::http::HeaderValue;

        pub(in crate::http) fn oidc_login() -> OidcLogin {
            login_at("https://Iggy.Example.com:443/")
        }

        fn login_at(public_url: &str) -> OidcLogin {
            OidcLogin::build(&enabled_at(public_url))
                .expect("a complete section builds")
                .expect("the section is enabled")
        }

        fn session_id() -> SessionId {
            "abcdefgh12345678".parse().expect("a session ID")
        }

        fn cookies(values: &[&'static str]) -> HeaderMap {
            values
                .iter()
                .map(|value| (header::COOKIE, HeaderValue::from_static(value)))
                .collect()
        }

        #[test]
        fn given_public_url_when_building_should_normalize_its_origin() {
            let oidc = oidc_login();
            assert_eq!(oidc.origin, "https://iggy.example.com");
            assert_eq!(oidc.login_url, "https://iggy.example.com/auth/login");
            assert_eq!(
                login_at("http://localhost:3000").origin,
                "http://localhost:3000"
            );
        }

        #[test]
        fn given_https_when_writing_cookies_should_tie_them_to_the_host() {
            let oidc = oidc_login();
            assert_eq!(
                oidc.set_cookie(StepCookie::Login("state"), "value"),
                "__Host-iggy_oidc_login_state=value; Path=/; Max-Age=600; HttpOnly; SameSite=Lax; Secure"
            );
            assert_eq!(
                oidc.clear_cookie(StepCookie::Session(&session_id())),
                "__Host-iggy_oidc_session_abcdefgh12345678=; Path=/; Max-Age=0; HttpOnly; SameSite=Strict; Secure"
            );
        }

        #[test]
        fn given_plain_http_when_writing_cookies_should_limit_them_to_their_route() {
            let oidc = login_at("http://localhost:3000");
            assert_eq!(
                oidc.set_cookie(StepCookie::Login("state"), "value"),
                "iggy_oidc_login_state=value; Path=/auth/callback; Max-Age=600; HttpOnly; SameSite=Lax"
            );
            assert_eq!(
                oidc.set_cookie(StepCookie::Session(&session_id()), "value"),
                "iggy_oidc_session_abcdefgh12345678=value; Path=/auth/session; Max-Age=60; HttpOnly; SameSite=Strict"
            );
        }

        #[test]
        fn given_several_cookies_when_reading_one_should_match_its_whole_name() {
            let headers = cookies(&[
                "a=1; iggy_oidc_session_abcdefgh=no",
                "iggy_oidc_session_abcdefgh12345678=yes; b=2",
            ]);
            let oidc = login_at("http://localhost:3000");
            assert_eq!(
                oidc.cookie(&headers, StepCookie::Session(&session_id())),
                Some("yes")
            );
            assert_eq!(oidc.cookie(&headers, StepCookie::Login("state")), None);
            assert_eq!(
                oidc.cookie(&HeaderMap::new(), StepCookie::Session(&session_id())),
                None
            );
        }

        #[test]
        fn given_https_when_reading_a_cookie_without_the_host_prefix_should_ignore_it() {
            let headers = cookies(&[
                "iggy_oidc_session_abcdefgh12345678=planted; iggy_oidc_login_state=planted",
            ]);
            let oidc = oidc_login();
            assert_eq!(
                oidc.cookie(&headers, StepCookie::Session(&session_id())),
                None
            );
            assert_eq!(oidc.cookie(&headers, StepCookie::Login("state")), None);
        }
    }
}
