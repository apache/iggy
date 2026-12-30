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

//! The `[http]` section: the REST API listener, CORS, JWT, metrics and TLS.

use configs::{ConfigEnv, DisplayFromStrOrNumber};
use iggy_common::IggyByteSize;
use iggy_common::IggyDuration;
use iggy_common::IggyError;
use iggy_common::IggyExpiry;
use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey};
use serde::{Deserialize, Serialize};
use serde_with::serde_as;
use std::collections::BTreeMap;
use url::Url;

use crate::common::defaults::SERVER_CONFIG;

/// Every `http.jwt.algorithm` the server can sign and verify with, and the
/// `jsonwebtoken` algorithm each names.
///
/// HMAC only, because [`HttpJwtConfig::get_encoding_key`] builds its key from a
/// shared secret and there is no PEM loading path. `jsonwebtoken::encode`
/// refuses a header algorithm whose family does not match the key, so an
/// asymmetric algorithm would boot clean and then fail every login.
pub const HMAC_JWT_ALGORITHMS: [(&str, Algorithm); 3] = [
    ("HS256", Algorithm::HS256),
    ("HS384", Algorithm::HS384),
    ("HS512", Algorithm::HS512),
];

/// An outside token issuer whose JWTs the HTTP API accepts, one entry of
/// `http.jwt.trusted_issuers` (application-to-application authentication).
#[derive(Debug, Deserialize, Serialize, Clone, ConfigEnv)]
pub struct TrustedIssuerConfig {
    /// The `iss` claim that tokens of this issuer carry.
    pub issuer: String,
    /// The `aud` claim that tokens of this issuer must carry.
    pub audience: String,
    /// URL of the JWKS document with the public keys of this issuer. The
    /// server fetches it on a key id that it does not know yet.
    pub jwks_url: String,
    /// The iggy user every token from this issuer acts as.
    #[serde(default)]
    pub username: String,
}

/// The `[http]` section: the REST API listener.
#[derive(Debug, Deserialize, Serialize, Clone, ConfigEnv)]
pub struct HttpConfig {
    /// Start the HTTP listener.
    pub enabled: bool,
    /// Bind address as `HOST:PORT`. In cluster mode the port comes from the
    /// `ports.http` entry of this node in `cluster.nodes`.
    pub address: String,
    /// Largest request body the server accepts. It also bounds the largest
    /// batch that an HTTP produce request can carry.
    #[config_env(leaf)]
    pub max_request_size: IggyByteSize,
    /// Serve the embedded web UI at `/ui`. It needs a server built with the
    /// `iggy-web` feature.
    pub web_ui: bool,
    /// Cross-origin resource sharing rules.
    pub cors: HttpCorsConfig,
    /// Signing and checking of the JWTs that the API issues.
    pub jwt: HttpJwtConfig,
    /// Single sign-on of the embedded web UI.
    #[serde(default)]
    pub oidc: HttpOidcConfig,
    /// The metrics endpoint.
    pub metrics: HttpMetricsConfig,
    /// TLS for the HTTP listener.
    pub tls: HttpTlsConfig,
}

/// The `[http.cors]` section: cross-origin resource sharing (CORS) rules.
#[derive(Debug, Deserialize, Serialize, Clone, ConfigEnv)]
pub struct HttpCorsConfig {
    /// Answer cross-origin requests with the rules below.
    pub enabled: bool,
    /// HTTP methods that a cross-origin request may use.
    pub allowed_methods: Vec<String>,
    /// Origins that may send cross-origin requests. `*` as the first entry
    /// allows every origin, and `*` in any other position fails validation.
    pub allowed_origins: Vec<String>,
    /// Request headers that a cross-origin request may send.
    pub allowed_headers: Vec<String>,
    /// Response headers that a browser may read on a cross-origin response.
    pub exposed_headers: Vec<String>,
    /// Allow cookies and HTTP authentication on cross-origin requests. It
    /// needs explicit origins, allowed headers and exposed headers, with no
    /// wildcard.
    pub allow_credentials: bool,
    /// Allow requests from private networks.
    pub allow_private_network: bool,
}

/// The `[http.jwt]` section: the JWTs that the HTTP API issues and checks.
#[serde_as]
#[derive(Debug, Deserialize, Serialize, Clone, ConfigEnv)]
pub struct HttpJwtConfig {
    /// Signing algorithm, one of the names in [`HMAC_JWT_ALGORITHMS`].
    pub algorithm: String,
    /// The `iss` claim of issued tokens.
    pub issuer: String,
    /// The `aud` claim of issued tokens.
    pub audience: String,
    /// `iss` claims that a token may carry to pass validation.
    pub valid_issuers: Vec<String>,
    /// `aud` claims that a token may carry to pass validation.
    pub valid_audiences: Vec<String>,
    /// Lifetime of an issued access token.
    #[config_env(leaf)]
    #[serde_as(as = "DisplayFromStrOrNumber")]
    pub access_token_expiry: IggyExpiry,
    /// Clock difference between nodes and clients that token validation
    /// tolerates.
    #[config_env(leaf)]
    #[serde_as(as = "DisplayFromStrOrNumber")]
    pub clock_skew: IggyDuration,
    /// Delay after issue before a token becomes valid (the `nbf` claim).
    #[config_env(leaf)]
    #[serde_as(as = "DisplayFromStrOrNumber")]
    pub not_before: IggyDuration,
    // skip_serializing keeps the secrets out of the runtime current_config.toml
    // (and the diagnostic snapshot that cats it). The live secrets are read from
    // env / on-disk config at boot, never from the snapshot.
    /// Secret that signs tokens. When empty, the server uses
    /// `decoding_secret`. With both empty, the server derives a key from
    /// `cluster.auth.shared_secret` when clustering and cluster authentication
    /// are enabled. Otherwise it generates a key at startup.
    #[serde(default, skip_serializing)]
    #[config_env(secret)]
    pub encoding_secret: String,
    /// Secret that checks token signatures, with the same fallback as
    /// `encoding_secret`.
    #[serde(default, skip_serializing)]
    #[config_env(secret)]
    pub decoding_secret: String,
    /// Read both secrets as base64. When false, they are plain text.
    pub use_base64_secret: bool,
    /// Outside issuers whose tokens the API accepts. `None` accepts only
    /// tokens that this server signed.
    #[serde(default)]
    pub trusted_issuers: Option<Vec<TrustedIssuerConfig>>,
}

/// The `[http.oidc]` section: sign-in to the embedded web UI through an
/// OIDC provider.
///
/// Unknown keys fail the boot, because a misspelled `required_claims` would
/// otherwise drop the restriction without a word.
#[derive(Debug, Deserialize, Serialize, Clone, ConfigEnv)]
#[serde(default, deny_unknown_fields)]
pub struct HttpOidcConfig {
    /// Serve the single sign-on routes under `/auth`.
    pub enabled: bool,
    /// Name of the provider on the sign-in button.
    #[config_env(raw_string)]
    pub display_name: String,
    /// Issuer URL of the provider, exactly as its discovery document gives it.
    pub issuer: String,
    /// Client ID that the provider assigned to this server. It is also the
    /// `aud` claim that an ID token must carry.
    #[config_env(raw_string)]
    pub client_id: String,
    // skip_serializing for the same reason as the JWT secrets above.
    /// Client secret that the provider assigned. Empty for a public client,
    /// which PKCE alone protects.
    #[serde(skip_serializing)]
    #[config_env(secret, raw_string)]
    pub client_secret: String,
    /// Origin at which browsers reach this server, without a path. The
    /// callback URL is this origin plus `/auth/callback`.
    pub public_url: String,
    /// Scopes to request. `openid` is required.
    #[config_env(raw_string)]
    pub scopes: Vec<String>,
    /// Claim whose value is the Iggy username.
    #[config_env(raw_string)]
    pub username_claim: String,
    /// Claims that must be present with the given value. A list claim matches
    /// when it contains the value. It can only be set in the config file, and
    /// a variable for it fails the boot.
    #[config_env(skip)]
    pub required_claims: BTreeMap<String, String>,
}

/// The `[http.metrics]` section: the Prometheus metrics endpoint.
#[derive(Debug, Deserialize, Serialize, Clone, ConfigEnv)]
pub struct HttpMetricsConfig {
    /// Serve the metrics endpoint.
    pub enabled: bool,
    /// Route of the metrics endpoint, for example `/metrics`. A scrape needs
    /// a bearer credential, as every other read does.
    pub endpoint: String,
    /// Export the per-topic series. A scrape walks every topic to build them,
    /// so a node with many topics can turn them off.
    #[serde(default = "default_topic_gauges")]
    pub topic_gauges: bool,
}

fn default_topic_gauges() -> bool {
    SERVER_CONFIG.http.metrics.topic_gauges
}

/// A JWT secret and how to turn it into key bytes.
#[derive(Debug)]
pub enum JwtSecret {
    /// The secret text is the key.
    Default(String),
    /// The secret text is base64, and its decoded bytes are the key.
    Base64(String),
}

/// The `[http.tls]` section: TLS for the HTTP listener.
#[derive(Debug, Deserialize, Serialize, Clone, ConfigEnv)]
pub struct HttpTlsConfig {
    /// Serve HTTPS in place of plain HTTP.
    pub enabled: bool,
    /// Path of the PEM certificate file.
    pub cert_file: String,
    /// Path of the PEM private key file.
    pub key_file: String,
}

impl HttpOidcConfig {
    /// `public_url` as a browser writes it in an `Origin` header: lowercase
    /// host, no default port, no trailing slash. `None` when it is not a URL.
    #[must_use]
    pub fn public_origin(&self) -> Option<String> {
        let url = Url::parse(&self.public_url).ok()?;
        Some(url.origin().ascii_serialization())
    }
}

impl HttpJwtConfig {
    /// The `jsonwebtoken` algorithm that `algorithm` names.
    ///
    /// # Errors
    /// Returns [`IggyError::InvalidJwtAlgorithm`] when `algorithm` is not in
    /// [`HMAC_JWT_ALGORITHMS`].
    pub fn get_algorithm(&self) -> Result<Algorithm, IggyError> {
        HMAC_JWT_ALGORITHMS
            .iter()
            .find(|(name, _)| *name == self.algorithm)
            .map(|(_, algorithm)| *algorithm)
            .ok_or_else(|| IggyError::InvalidJwtAlgorithm(self.algorithm.clone()))
    }

    /// `decoding_secret`, tagged by `use_base64_secret`.
    #[must_use]
    pub fn get_decoding_secret(&self) -> JwtSecret {
        self.get_secret(&self.decoding_secret)
    }

    /// `encoding_secret`, tagged by `use_base64_secret`.
    #[must_use]
    pub fn get_encoding_secret(&self) -> JwtSecret {
        self.get_secret(&self.encoding_secret)
    }

    /// The key that checks token signatures, built from `decoding_secret`.
    ///
    /// # Errors
    /// Returns [`IggyError::InvalidJwtSecret`] when `decoding_secret` is empty
    /// or is not valid base64 while `use_base64_secret` is set.
    pub fn get_decoding_key(&self) -> Result<DecodingKey, IggyError> {
        if self.decoding_secret.is_empty() {
            return Err(IggyError::InvalidJwtSecret);
        }

        match self.get_decoding_secret() {
            JwtSecret::Default(ref secret) => DecodingKey::from_secret(secret.as_ref()),
            JwtSecret::Base64(ref secret) => DecodingKey::from_base64_secret(secret),
        }
        .map_err(|_| IggyError::InvalidJwtSecret)
    }

    /// The key that signs tokens, built from `encoding_secret`.
    ///
    /// # Errors
    /// Returns [`IggyError::InvalidJwtSecret`] when `encoding_secret` is empty
    /// or is not valid base64 while `use_base64_secret` is set.
    pub fn get_encoding_key(&self) -> Result<EncodingKey, IggyError> {
        if self.encoding_secret.is_empty() {
            return Err(IggyError::InvalidJwtSecret);
        }

        match self.get_encoding_secret() {
            JwtSecret::Default(ref secret) => EncodingKey::from_secret(secret.as_ref()),
            JwtSecret::Base64(ref secret) => EncodingKey::from_base64_secret(secret),
        }
        .map_err(|_| IggyError::InvalidJwtSecret)
    }

    fn get_secret(&self, secret: &str) -> JwtSecret {
        if self.use_base64_secret {
            JwtSecret::Base64(secret.to_string())
        } else {
            JwtSecret::Default(secret.to_string())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn get_algorithm_accepts_only_hmac() {
        for (name, expected) in HMAC_JWT_ALGORITHMS {
            let config = HttpJwtConfig {
                algorithm: name.to_string(),
                ..HttpJwtConfig::default()
            };
            assert_eq!(config.get_algorithm(), Ok(expected));
        }
        for asymmetric in ["RS256", "RS384", "RS512", "ES256", "EdDSA"] {
            let config = HttpJwtConfig {
                algorithm: asymmetric.to_string(),
                ..HttpJwtConfig::default()
            };
            assert!(
                config.get_algorithm().is_err(),
                "{asymmetric} has no key material and must not resolve"
            );
        }
    }

    #[test]
    fn jwt_secrets_are_never_serialized() {
        // current_config.toml (and the diagnostic snapshot that cats it) is
        // produced by serializing this struct, so the JWT secrets must not
        // survive a serialize. Built via deserialize to skip enumerating the
        // duration fields; skip_serializing is format-agnostic, so a JSON dump
        // proves the toml path too.
        let json = r#"{
            "algorithm": "HS256",
            "issuer": "iggy.apache.org",
            "audience": "iggy.apache.org",
            "valid_issuers": ["iggy.apache.org"],
            "valid_audiences": ["iggy.apache.org"],
            "access_token_expiry": "1 h",
            "clock_skew": "5 s",
            "not_before": "0 s",
            "encoding_secret": "encoding-MUST-NOT-be-persisted",
            "decoding_secret": "decoding-MUST-NOT-be-persisted",
            "use_base64_secret": false
        }"#;
        let config: HttpJwtConfig = serde_json::from_str(json).expect("deserialize jwt config");
        let serialized = serde_json::to_string(&config).expect("serialize jwt config");
        assert!(
            !serialized.contains("MUST-NOT-be-persisted"),
            "JWT secret leaked into serialized config: {serialized}"
        );
    }
}
