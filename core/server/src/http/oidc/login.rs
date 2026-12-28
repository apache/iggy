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

use super::claims::ClaimPolicy;
use super::provider::Provider;
use super::{CALLBACK_PATH, LOGIN_PATH};
use crate::external_auth::get_http_client;
use crate::server_error::ServerError;

pub(super) const LOGIN_COOKIE: &str = "iggy_oidc_login";
pub(super) const SESSION_COOKIE: &str = "iggy_oidc_session";
/// Time to sign in at the provider, which can include a second factor.
pub(super) const LOGIN_COOKIE_MAX_AGE_SECS: u32 = 600;
/// Time for the UI to load and collect its token.
pub(super) const SESSION_COOKIE_MAX_AGE_SECS: u32 = 60;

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
    display_name: String,
    #[cfg_attr(
        not(feature = "iggy-web"),
        expect(dead_code, reason = "only the embedded UI reads it")
    )]
    login_url: String,
    pub(super) origin: String,
    secure_cookies: bool,
    pub(super) provider: Provider,
    pub(super) policy: ClaimPolicy,
    pub(super) callbacks: Semaphore,
}

#[derive(Clone, Copy)]
pub(super) enum SameSite {
    /// Sent when the provider redirects the browser back.
    Lax,
    /// Sent only on requests from this site.
    Strict,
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
            login_url: format!("{origin}{LOGIN_PATH}"),
            secure_cookies: origin.starts_with("https://"),
            provider: Provider::new(http, format!("{origin}{CALLBACK_PATH}")),
            policy: ClaimPolicy::new(config),
            callbacks: Semaphore::new(MAX_CONCURRENT_CALLBACKS),
            origin,
        }))
    }

    /// A `Set-Cookie` value. A `max_age_secs` of 0 clears the cookie.
    pub(super) fn cookie(
        &self,
        name: &str,
        value: &str,
        path: &str,
        same_site: SameSite,
        max_age_secs: u32,
    ) -> String {
        let same_site = match same_site {
            SameSite::Lax => "Lax",
            SameSite::Strict => "Strict",
        };
        let secure = if self.secure_cookies { "; Secure" } else { "" };
        format!(
            "{name}={value}; Path={path}; Max-Age={max_age_secs}; HttpOnly; SameSite={same_site}{secure}"
        )
    }
}

#[cfg(feature = "iggy-web")]
impl OidcLogin {
    pub fn display_name(&self) -> &str {
        &self.display_name
    }

    /// Absolute, because the login cookie only returns to the callback when
    /// the sign-in starts at `public_url`.
    pub fn login_url(&self) -> &str {
        &self.login_url
    }
}

pub(super) fn cookie_value<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(';'))
        .filter_map(|pair| pair.trim().split_once('='))
        .find_map(|(key, value)| (key == name).then_some(value))
}

#[cfg(test)]
pub(in crate::http) mod tests {
    use super::*;
    use axum::http::HeaderValue;
    use configs::http::HttpOidcConfig;
    use message_bus::transports::tls::install_default_crypto_provider;

    pub(in crate::http) fn oidc_login() -> OidcLogin {
        login_at("https://Iggy.Example.com:443/")
    }

    fn login_at(public_url: &str) -> OidcLogin {
        install_default_crypto_provider();
        let http = HttpConfig {
            oidc: HttpOidcConfig {
                enabled: true,
                display_name: "Example".to_owned(),
                issuer: "https://idp.example.com".to_owned(),
                client_id: "iggy".to_owned(),
                public_url: public_url.to_owned(),
                ..HttpOidcConfig::default()
            },
            ..HttpConfig::default()
        };
        OidcLogin::build(&http)
            .expect("a complete section builds")
            .expect("the section is enabled")
    }

    fn cookies(values: &[&'static str]) -> HeaderMap {
        values
            .iter()
            .map(|value| (header::COOKIE, HeaderValue::from_static(value)))
            .collect()
    }

    #[test]
    fn given_disabled_section_when_building_should_serve_no_single_sign_on() {
        assert!(
            OidcLogin::build(&HttpConfig::default())
                .expect("the default builds")
                .is_none()
        );
    }

    #[test]
    fn given_public_url_when_building_should_normalize_its_origin() {
        let oidc = oidc_login();
        assert_eq!(oidc.origin, "https://iggy.example.com");
        assert_eq!(oidc.login_url(), "https://iggy.example.com/auth/login");
        assert_eq!(
            login_at("http://localhost:3000").origin,
            "http://localhost:3000"
        );
    }

    #[test]
    fn given_scheme_of_public_url_when_writing_a_cookie_should_mark_https_as_secure() {
        assert_eq!(
            oidc_login().cookie("name", "value", "/auth/session", SameSite::Strict, 60),
            "name=value; Path=/auth/session; Max-Age=60; HttpOnly; SameSite=Strict; Secure"
        );
        assert_eq!(
            login_at("http://localhost:3000").cookie("name", "", "/", SameSite::Lax, 0),
            "name=; Path=/; Max-Age=0; HttpOnly; SameSite=Lax"
        );
    }

    #[test]
    fn given_several_cookies_when_reading_one_should_match_its_whole_name() {
        let headers = cookies(&[
            "a=1; iggy_oidc_session_old=no",
            "iggy_oidc_session=yes; b=2",
        ]);
        assert_eq!(cookie_value(&headers, SESSION_COOKIE), Some("yes"));
        assert_eq!(cookie_value(&headers, LOGIN_COOKIE), None);
        assert_eq!(cookie_value(&HeaderMap::new(), LOGIN_COOKIE), None);
    }
}
