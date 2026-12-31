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

//! The calls to the OIDC provider: its discovery document, the code
//! exchange, the check of the ID token and the `UserInfo` endpoint.
//!
//! A response body of the provider is never logged, because it can hold
//! tokens. Of an error response only a code that RFC 6749 defines is logged.

use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt::Display;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use aws_lc_rs::digest;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use configs::http::HttpConfig;
use iggy_common::IggyError;
use jsonwebtoken::errors::ErrorKind;
use jsonwebtoken::{Algorithm, Validation, decode, decode_header};
use secrecy::{ExposeSecret, SecretString};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio::sync::Mutex;
use tracing::{debug, warn};
use url::Url;

use super::attempt::{LoginAttempt, SignInError};
use super::claims::{ClaimPolicy, Claims, add_userinfo};
use crate::external_auth::{WarnThrottle, get_http_client, read_capped_body};
use crate::http::jwks::JwksClient;

/// Longest wait for one call to the provider.
const CALL_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a discovery document is used before it is read again.
const DISCOVERY_MAX_AGE: Duration = Duration::from_hours(1);
/// Longest wait for a newer document while the old one still works.
const DISCOVERY_REFRESH_TIMEOUT: Duration = Duration::from_secs(2);
/// Gap before the next try after a failed refresh. That try gets the full
/// [`CALL_TIMEOUT`], so a provider that is always slow can still be refreshed.
const DISCOVERY_REFRESH_RETRY: Duration = Duration::from_mins(1);
/// Shortest gap between two finished reads while there is no document to use,
/// so sign-in attempts cannot flood a provider that is down. A read whose
/// client disconnects does not count, but only one runs at a time.
const DISCOVERY_RETRY_INTERVAL: Duration = Duration::from_secs(10);

thread_local! {
    // Counted apart for each call and fault. A callback with an invented code
    // makes the code exchange fail, and must not hide the failure of another
    // call. Both parts of the key are fixed words, so the map stays small.
    static FAULT_WARNS: RefCell<HashMap<(&'static str, Fault), WarnThrottle>> =
        RefCell::new(HashMap::new());
}

const DISCOVERY: &str = "discovery";
const CODE_EXCHANGE: &str = "code exchange";

/// Algorithms that an ID token may be signed with. Each needs a public key,
/// so neither `none` nor an HMAC over a known value passes.
const ID_TOKEN_ALGORITHMS: [Algorithm; 8] = [
    Algorithm::RS256,
    Algorithm::RS384,
    Algorithm::RS512,
    Algorithm::PS256,
    Algorithm::PS384,
    Algorithm::PS512,
    Algorithm::ES256,
    Algorithm::ES384,
];

/// The provider that `[http.oidc]` names.
pub(super) struct Provider {
    issuer: String,
    client_id: String,
    client_secret: SecretString,
    redirect_uri: String,
    scope: String,
    clock_skew_secs: u64,
    /// Replaced as a whole, so sign-ins can use it while one of them reads a
    /// newer document.
    discovery: ArcSwap<Discovery>,
    /// Held by the sign-in that reads the document.
    discovery_read: Mutex<()>,
}

#[derive(Default)]
struct Discovery {
    endpoints: Option<Arc<Endpoints>>,
    read_at: Option<Instant>,
    /// Whether the last read failed and left an old document in use.
    refresh_failed: bool,
}

/// The members of a discovery document that a sign-in reads.
#[derive(Debug, Deserialize)]
struct Endpoints {
    issuer: String,
    authorization_endpoint: String,
    token_endpoint: String,
    jwks_uri: String,
    userinfo_endpoint: Option<String>,
    token_endpoint_auth_methods_supported: Option<Vec<String>>,
    /// The keys of `jwks_uri`. A newer document takes them over only while it
    /// names the same URL, because another key set can use a key ID again.
    #[serde(skip, default = "empty_key_cache")]
    jwks: Arc<JwksClient>,
}

#[derive(Deserialize)]
struct TokenResponse {
    id_token: SecretString,
    access_token: Option<SecretString>,
}

#[derive(Deserialize)]
struct ErrorBody {
    error: String,
}

/// Why a call to the provider failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Fault {
    Refused,
    Unreachable,
    UnexpectedBody,
    NoClientAuth,
}

/// How the client proves itself at the token endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClientAuth {
    /// A public client, which only PKCE protects.
    Public,
    Basic,
    Post,
}

impl Provider {
    pub fn new(http: &HttpConfig, redirect_uri: String) -> Self {
        let config = &http.oidc;
        Self {
            issuer: config.issuer.clone(),
            client_id: config.client_id.clone(),
            client_secret: SecretString::from(config.client_secret.clone()),
            redirect_uri,
            scope: config.scopes.join(" "),
            clock_skew_secs: u64::from(http.jwt.clock_skew.as_secs()),
            discovery: ArcSwap::default(),
            discovery_read: Mutex::default(),
        }
    }

    /// The provider URL that starts the sign-in of `attempt`.
    ///
    /// # Errors
    ///
    /// Returns [`SignInError::ProviderUnavailable`] without a usable discovery
    /// document.
    pub async fn authorization_url(&self, attempt: &LoginAttempt) -> Result<String, SignInError> {
        let endpoints = self.endpoints().await?;
        let challenge = pkce_challenge(&attempt.verifier);
        // Keeps a query that the endpoint already has.
        Url::parse_with_params(
            &endpoints.authorization_endpoint,
            [
                ("response_type", "code"),
                ("client_id", &self.client_id),
                ("redirect_uri", &self.redirect_uri),
                ("scope", &self.scope),
                ("state", &attempt.state),
                ("nonce", &attempt.nonce),
                ("code_challenge", &challenge),
                ("code_challenge_method", "S256"),
            ],
        )
        .map(String::from)
        .map_err(|error| unavailable("authorization URL", &error))
    }

    /// Exchange `code` and return the verified claims of the user. The
    /// `UserInfo` endpoint is only called for claims that `policy` reads and
    /// the ID token lacks: OIDC Core 5.4 lets a provider give the
    /// `email` and `profile` claims there alone.
    ///
    /// # Errors
    ///
    /// Returns why the provider or one of its tokens was refused.
    pub async fn claims(
        &self,
        code: &SecretString,
        attempt: &LoginAttempt,
        policy: &ClaimPolicy,
    ) -> Result<Claims, SignInError> {
        let endpoints = self.endpoints().await?;
        let tokens = self.exchange_code(&endpoints, code, attempt).await?;
        let mut claims = self
            .verify_id_token(&endpoints, tokens.id_token.expose_secret(), &attempt.nonce)
            .await?;
        if !policy.is_covered_by(&claims)
            && let Some(endpoint) = &endpoints.userinfo_endpoint
            && let Some(access_token) = &tokens.access_token
        {
            let userinfo = userinfo(endpoint, access_token, &claims).await?;
            add_userinfo(&mut claims, userinfo);
        }
        Ok(claims)
    }

    /// The discovery document, read on first use and again once it is old. One
    /// sign-in reads it at a time. The others go on with the old document, and
    /// wait for the read only when there is none. An old document stays in use
    /// while the provider cannot give a new one.
    async fn endpoints(&self) -> Result<Arc<Endpoints>, SignInError> {
        let known = self.discovery.load_full();
        if !known.is_due() {
            return known.usable();
        }
        self.refresh(&known, known.read_limit()).await
    }

    /// `limit` covers the wait for the read of another sign-in too. That one
    /// can disconnect and leave the read to this one.
    async fn refresh(
        &self,
        known: &Discovery,
        limit: Duration,
    ) -> Result<Arc<Endpoints>, SignInError> {
        let started = Instant::now();
        let _reading = match (self.discovery_read.try_lock(), &known.endpoints) {
            (Ok(reading), _) => reading,
            (Err(_), Some(old)) => return Ok(Arc::clone(old)),
            (Err(_), None) => {
                within_timeout(DISCOVERY, limit, async {
                    Ok(self.discovery_read.lock().await)
                })
                .await?
            }
        };
        // Another sign-in may have finished the read during the wait.
        let latest = self.discovery.load_full();
        if !latest.is_due() {
            return latest.usable();
        }
        let mut read = self
            .read_discovery(limit.saturating_sub(started.elapsed()))
            .await;
        if let (Ok(new), Some(old)) = (&mut read, &latest.endpoints)
            && new.jwks_uri == old.jwks_uri
        {
            new.jwks = Arc::clone(&old.jwks);
        }
        // Stored after the read, so a client that disconnects during it does
        // not use up the attempt for everyone else.
        let refresh_failed = read.is_err();
        let current = Arc::new(Discovery {
            endpoints: read.map_or_else(|_| latest.endpoints.clone(), |new| Some(Arc::new(new))),
            read_at: Some(Instant::now()),
            refresh_failed,
        });
        self.discovery.store(Arc::clone(&current));
        current.usable()
    }

    async fn read_discovery(&self, limit: Duration) -> Result<Endpoints, SignInError> {
        let url = format!(
            "{}/.well-known/openid-configuration",
            self.issuer.trim_end_matches('/')
        );
        let request = client()?
            .get(&url)
            .map_err(|error| unavailable(DISCOVERY, &error))?;
        // Any refusal here means a wrong issuer, not a refused sign-in.
        let document = send(DISCOVERY, limit, request)
            .await
            .map_err(|_| SignInError::ProviderUnavailable)?;
        let endpoints: Endpoints = parse(DISCOVERY, &document)?;
        endpoints.check(&self.issuer)?;
        Ok(endpoints)
    }

    async fn exchange_code(
        &self,
        endpoints: &Endpoints,
        code: &SecretString,
        attempt: &LoginAttempt,
    ) -> Result<TokenResponse, SignInError> {
        const CALL: &str = CODE_EXCHANGE;
        let secret = self.client_secret.expose_secret();
        let mut form = vec![
            ("grant_type", "authorization_code"),
            ("code", code.expose_secret()),
            ("redirect_uri", &self.redirect_uri),
            ("code_verifier", &attempt.verifier),
        ];
        let mut request = client()?
            .post(&endpoints.token_endpoint)
            .map_err(|error| unavailable(CALL, &error))?;
        match endpoints.client_auth(!secret.is_empty())? {
            ClientAuth::Public => form.push(("client_id", &self.client_id)),
            ClientAuth::Post => {
                form.extend([
                    ("client_id", self.client_id.as_str()),
                    ("client_secret", secret),
                ]);
            }
            ClientAuth::Basic => {
                request = request
                    .basic_auth(form_encode(&self.client_id), Some(form_encode(secret)))
                    .map_err(|error| unavailable(CALL, &error))?;
            }
        }
        let request = request
            .form(&form)
            .map_err(|error| unavailable(CALL, &error))?;
        parse(CALL, &send(CALL, CALL_TIMEOUT, request).await?)
    }

    /// Check the signature of an ID token and the claims that tie it to this
    /// client and to this sign-in (OIDC Core 3.1.3.7).
    async fn verify_id_token(
        &self,
        endpoints: &Endpoints,
        id_token: &str,
        nonce: &str,
    ) -> Result<Claims, SignInError> {
        let header = decode_header(id_token).map_err(|error| {
            warn!(%error, "single sign-on refused: the ID token has no readable header");
            SignInError::InvalidIdToken
        })?;
        if !ID_TOKEN_ALGORITHMS.contains(&header.alg) {
            warn!(algorithm = ?header.alg, "single sign-on refused: ID token algorithm");
            return Err(SignInError::InvalidIdToken);
        }
        let Some(key_id) = header.kid.as_deref() else {
            warn!("single sign-on refused: the ID token names no key id");
            return Err(SignInError::InvalidIdToken);
        };
        let mut validation = Validation::new(header.alg);
        validation.set_required_spec_claims(&["exp", "iss", "aud", "sub"]);
        validation.set_issuer(&[&self.issuer]);
        validation.set_audience(&[&self.client_id]);
        validation.validate_nbf = true;
        validation.leeway = self.clock_skew_secs;

        let (jwks, jwks_uri) = (&endpoints.jwks, &endpoints.jwks_uri);
        let no_key = |error: IggyError| {
            warn!(%error, key_id, "single sign-on refused: no signing key");
            if matches!(error, IggyError::CannotFetchJwks(_)) {
                SignInError::ProviderUnavailable
            } else {
                SignInError::InvalidIdToken
            }
        };
        let key = jwks.get_key(&self.issuer, jwks_uri, key_id).await;
        let mut verified = decode::<Claims>(id_token, &key.map_err(no_key)?, &validation);
        // The provider may have replaced the key and kept its ID.
        if verified.as_ref().is_err_and(is_key_mismatch) {
            let latest = jwks.reread_key(&self.issuer, jwks_uri, key_id).await;
            verified = decode::<Claims>(id_token, &latest.map_err(no_key)?, &validation);
        }
        let claims = verified
            .map_err(|error| {
                warn!(%error, "single sign-on refused: the ID token is not valid");
                SignInError::InvalidIdToken
            })?
            .claims;

        if claims.get("nonce").and_then(Value::as_str) != Some(nonce) {
            warn!("single sign-on refused: the ID token belongs to another sign-in");
            return Err(SignInError::InvalidIdToken);
        }
        if !is_authorized_party(&claims, &self.client_id) {
            warn!("single sign-on refused: the ID token was issued to another client");
            return Err(SignInError::InvalidIdToken);
        }
        Ok(claims)
    }
}

impl Discovery {
    fn is_due(&self) -> bool {
        let max_age = match (&self.endpoints, self.refresh_failed) {
            (None, _) => DISCOVERY_RETRY_INTERVAL,
            (Some(_), false) => DISCOVERY_MAX_AGE,
            (Some(_), true) => DISCOVERY_REFRESH_RETRY,
        };
        self.read_at.is_none_or(|at| at.elapsed() >= max_age)
    }

    /// Longest wait for the next read.
    const fn read_limit(&self) -> Duration {
        if self.endpoints.is_some() && !self.refresh_failed {
            DISCOVERY_REFRESH_TIMEOUT
        } else {
            CALL_TIMEOUT
        }
    }

    fn usable(&self) -> Result<Arc<Endpoints>, SignInError> {
        self.endpoints
            .clone()
            .ok_or(SignInError::ProviderUnavailable)
    }
}

impl Endpoints {
    /// A document must describe the configured issuer and give URLs that can be
    /// called. An https issuer must not send the code or the client secret over
    /// plain http.
    fn check(&self, issuer: &str) -> Result<(), SignInError> {
        if self.issuer != issuer {
            warn!(
                configured = issuer,
                discovered = self.issuer,
                "single sign-on unavailable: http.oidc.issuer differs from the discovery document"
            );
            return Err(SignInError::ProviderUnavailable);
        }
        let needs_https = has_scheme(issuer, &["https"]);
        let schemes: &[&str] = if needs_https {
            &["https"]
        } else {
            &["https", "http"]
        };
        let endpoints = [
            ("authorization_endpoint", Some(&self.authorization_endpoint)),
            ("token_endpoint", Some(&self.token_endpoint)),
            ("jwks_uri", Some(&self.jwks_uri)),
            ("userinfo_endpoint", self.userinfo_endpoint.as_ref()),
        ];
        for (member, endpoint) in endpoints {
            if endpoint.is_some_and(|endpoint| !has_scheme(endpoint, schemes)) {
                warn!(
                    member,
                    needs_https,
                    "single sign-on unavailable: the discovery document names an unusable endpoint"
                );
                return Err(SignInError::ProviderUnavailable);
            }
        }
        Ok(())
    }

    /// Basic is the default of the specification when the document names no
    /// method.
    fn client_auth(&self, has_secret: bool) -> Result<ClientAuth, SignInError> {
        if !has_secret {
            return Ok(ClientAuth::Public);
        }
        let Some(methods) = &self.token_endpoint_auth_methods_supported else {
            return Ok(ClientAuth::Basic);
        };
        let supports = |method: &str| methods.iter().any(|supported| supported == method);
        if supports("client_secret_basic") {
            Ok(ClientAuth::Basic)
        } else if supports("client_secret_post") {
            Ok(ClientAuth::Post)
        } else {
            report(CODE_EXCHANGE, Fault::NoClientAuth, &methods.join(" "));
            Err(SignInError::ProviderUnavailable)
        }
    }
}

/// The claims of the `UserInfo` endpoint, which must name the subject of the
/// ID token (OIDC Core 5.3.2).
async fn userinfo(
    endpoint: &str,
    access_token: &SecretString,
    id_token: &Claims,
) -> Result<Claims, SignInError> {
    const CALL: &str = "userinfo";
    let request = client()?
        .get(endpoint)
        .and_then(|request| request.bearer_auth(access_token.expose_secret()))
        .map_err(|error| unavailable(CALL, &error))?;
    let userinfo: Claims = parse(CALL, &send(CALL, CALL_TIMEOUT, request).await?)?;
    let subject = id_token.get("sub").and_then(Value::as_str);
    if subject.is_none() || userinfo.get("sub").and_then(Value::as_str) != subject {
        warn!("single sign-on refused: userinfo describes another user than the ID token");
        return Err(SignInError::InvalidIdToken);
    }
    Ok(userinfo)
}

/// Apart from the client of `http.jwt.trusted_issuers`, whose cache is keyed
/// by issuer and could hold keys of another `jwks_url`.
fn empty_key_cache() -> Arc<JwksClient> {
    Arc::new(JwksClient::new(get_http_client))
}

fn client() -> Result<cyper::Client, SignInError> {
    get_http_client().map_err(|error| {
        warn!(error, "single sign-on unavailable: no HTTP client");
        SignInError::ProviderUnavailable
    })
}

/// Send a request and return the body of a successful response.
async fn send(
    call: &'static str,
    limit: Duration,
    request: cyper::RequestBuilder,
) -> Result<Vec<u8>, SignInError> {
    within_timeout(call, limit, async {
        let response = request
            .send()
            .await
            .map_err(|error| unavailable(call, &error))?;
        let status = response.status();
        let body = read_capped_body(response)
            .await
            .map_err(|error| unavailable(call, &error))?;
        if status.is_success() {
            return Ok(body);
        }
        let code = status.as_u16();
        let error = body_error_code(&body);
        report(
            call,
            Fault::Refused,
            &format_args!("HTTP {code}, error {error}"),
        );
        Err(if status.is_client_error() && code != 429 {
            SignInError::ProviderRejected
        } else {
            SignInError::ProviderUnavailable
        })
    })
    .await
}

async fn within_timeout<T>(
    call: &'static str,
    limit: Duration,
    work: impl Future<Output = Result<T, SignInError>>,
) -> Result<T, SignInError> {
    compio::time::timeout(limit, work)
        .await
        .unwrap_or_else(|_| Err(unavailable(call, &"timed out")))
}

fn unavailable(call: &'static str, error: &dyn Display) -> SignInError {
    report(call, Fault::Unreachable, error);
    SignInError::ProviderUnavailable
}

/// The error of `serde_json` can quote the input, so only its position is
/// logged.
fn parse<T: DeserializeOwned>(call: &'static str, body: &[u8]) -> Result<T, SignInError> {
    serde_json::from_slice(body).map_err(|error| {
        let (line, column) = (error.line(), error.column());
        report(
            call,
            Fault::UnexpectedBody,
            &format_args!("line {line}, column {column}"),
        );
        SignInError::ProviderUnavailable
    })
}

/// Log a failed call. Anyone can cause some of these with an invented cookie
/// and code, so each kind is a warning at most once per interval.
fn report(call: &'static str, fault: Fault, detail: &dyn Display) {
    let due = FAULT_WARNS.with_borrow_mut(|warns| {
        warns
            .entry((call, fault))
            .or_insert_with(WarnThrottle::new)
            .due()
    });
    let reason = fault.reason();
    if let Some(suppressed) = due {
        warn!(call, reason, %detail, suppressed, "single sign-on: a call to the provider failed");
    } else {
        debug!(call, reason, %detail, "single sign-on: a call to the provider failed");
    }
}

impl Fault {
    const fn reason(self) -> &'static str {
        match self {
            Self::Refused => "the provider refused it",
            Self::Unreachable => "the provider cannot be reached",
            Self::UnexpectedBody => "the provider sent an unexpected body",
            Self::NoClientAuth => {
                "the provider takes neither client_secret_basic nor client_secret_post"
            }
        }
    }
}

fn body_error_code(body: &[u8]) -> &'static str {
    serde_json::from_slice::<ErrorBody>(body).map_or("none", |body| known_error_code(&body.error))
}

/// An error code of RFC 6749 or OIDC, or a fixed word for any other text,
/// which could hold anything.
pub(super) fn known_error_code(code: &str) -> &'static str {
    const KNOWN: [&str; 15] = [
        "access_denied",
        "account_selection_required",
        "consent_required",
        "interaction_required",
        "invalid_client",
        "invalid_grant",
        "invalid_request",
        "invalid_scope",
        "invalid_token",
        "login_required",
        "server_error",
        "temporarily_unavailable",
        "unauthorized_client",
        "unsupported_grant_type",
        "unsupported_response_type",
    ];
    KNOWN
        .into_iter()
        .find(|known| *known == code)
        .unwrap_or("unrecognized")
}

/// Whether another key could verify the token. A key of another type or curve
/// than the token needs fails before the signature is compared.
fn is_key_mismatch(error: &jsonwebtoken::errors::Error) -> bool {
    matches!(
        error.kind(),
        ErrorKind::InvalidSignature | ErrorKind::InvalidKeyFormat | ErrorKind::InvalidEcdsaKey
    )
}

/// Whether an ID token was issued to this client. A token for several
/// audiences must say so in `azp`.
fn is_authorized_party(claims: &Claims, client_id: &str) -> bool {
    claims.get("azp").map_or_else(
        || {
            claims
                .get("aud")
                .and_then(Value::as_array)
                .is_none_or(|audiences| audiences.len() == 1)
        },
        |party| party.as_str() == Some(client_id),
    )
}

/// Whether `url` is an absolute URL with a host and one of `schemes`.
fn has_scheme(url: &str, schemes: &[&str]) -> bool {
    Url::parse(url).is_ok_and(|url| url.has_host() && schemes.contains(&url.scheme()))
}

/// The S256 challenge of a PKCE verifier: unpadded URL-safe base64 of its
/// SHA-256.
fn pkce_challenge(verifier: &str) -> String {
    let hash = digest::digest(&digest::SHA256, verifier.as_bytes());
    URL_SAFE_NO_PAD.encode(hash.as_ref())
}

/// Percent-encode one half of the Basic credentials, as RFC 6749 2.3.1 asks,
/// so a `:` or a `%` in it survives.
fn form_encode(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            encoded.push(char::from(byte));
        } else {
            encoded.push('%');
            encoded.push_str(&hex::encode_upper([byte]));
        }
    }
    encoded
}

#[cfg(test)]
mod tests {
    use super::*;
    use configs::http::HttpOidcConfig;
    use futures::poll;
    use jsonwebtoken::jwk::Jwk;
    use jsonwebtoken::{EncodingKey, Header, encode};
    use message_bus::transports::tls::install_default_crypto_provider;
    use serde_json::json;
    use std::io::{Read as _, Write as _};
    use std::net::TcpListener;
    use std::pin::pin;
    use std::task::Poll;
    use std::thread;

    fn endpoints(document: &Value) -> Endpoints {
        let mut merged = json!({
            "issuer": "https://idp.example.com",
            "authorization_endpoint": "https://idp.example.com/authorize",
            "token_endpoint": "https://idp.example.com/token",
            "jwks_uri": "https://idp.example.com/jwks",
        });
        for (key, value) in document.as_object().unwrap() {
            merged[key] = value.clone();
        }
        serde_json::from_value(merged).unwrap()
    }

    fn claims(value: Value) -> Claims {
        serde_json::from_value(value).expect("claims are an object")
    }

    /// A provider that takes connections and never answers.
    fn silent_provider() -> (TcpListener, Provider) {
        install_default_crypto_provider();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let http = HttpConfig {
            oidc: HttpOidcConfig {
                issuer: format!("http://{}", listener.local_addr().unwrap()),
                ..HttpOidcConfig::default()
            },
            ..HttpConfig::default()
        };
        (listener, Provider::new(&http, String::new()))
    }

    /// Answer one request with each of `bodies`, in that order.
    fn answer_with(listener: TcpListener, bodies: Vec<Value>) {
        // Not joined, because it waits forever when no request arrives.
        drop(thread::spawn(move || {
            for body in bodies {
                let (mut connection, _) = listener.accept().unwrap();
                let _: usize = connection.read(&mut [0; 4096]).unwrap();
                let body = body.to_string();
                let length = body.len();
                write!(
                    connection,
                    "HTTP/1.1 200 OK\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n{body}"
                )
                .unwrap();
            }
        }));
    }

    /// Refresh an old document that names the keys at `/jwks`, while the
    /// provider answers with `changes` to it. Returns the endpoints before and
    /// after.
    async fn refreshed_with(changes: &Value) -> (Arc<Endpoints>, Arc<Endpoints>) {
        let (listener, provider) = silent_provider();
        let issuer = provider.issuer.clone();
        let mut document = json!({
            "issuer": issuer,
            "authorization_endpoint": format!("{issuer}/authorize"),
            "token_endpoint": format!("{issuer}/token"),
            "jwks_uri": format!("{issuer}/jwks"),
        });
        let old = Arc::new(endpoints(&document));
        provider.discovery.store(Arc::new(Discovery {
            endpoints: Some(Arc::clone(&old)),
            read_at: None,
            refresh_failed: false,
        }));
        for (key, value) in changes.as_object().unwrap() {
            document[key] = value.clone();
        }
        answer_with(listener, vec![document]);
        let new = provider.endpoints().await.unwrap();
        (old, new)
    }

    #[compio::test]
    async fn given_newer_document_when_it_names_another_key_url_should_forget_the_old_keys() {
        let (old, same_url) = refreshed_with(&json!({"token_endpoint": "http://new/token"})).await;
        assert_eq!(same_url.token_endpoint, "http://new/token");
        assert!(Arc::ptr_eq(&old.jwks, &same_url.jwks));

        let (previous, other_url) = refreshed_with(&json!({"jwks_uri": "http://new/jwks"})).await;
        assert_eq!(other_url.jwks_uri, "http://new/jwks");
        assert!(!Arc::ptr_eq(&previous.jwks, &other_url.jwks));
    }

    #[compio::test]
    async fn given_replaced_key_with_the_same_id_when_verifying_should_read_the_keys_once_more() {
        const NONCE: &str = "nonce";
        const KEY_ID: &str = "only";
        let signing_key =
            EncodingKey::from_rsa_pem(include_bytes!("../../../../certs/iggy_key.pem")).unwrap();
        let mut current =
            serde_json::to_value(Jwk::from_encoding_key(&signing_key, Algorithm::RS256).unwrap())
                .unwrap();
        current["kid"] = json!(KEY_ID);
        let mut other_modulus = current.clone();
        let modulus = current["n"].as_str().unwrap();
        other_modulus["n"] = json!(format!("{}AAAA{}", &modulus[..4], &modulus[8..]));
        let other_type =
            json!({"kty": "EC", "kid": KEY_ID, "crv": "P-256", "x": "AQAB", "y": "AQAB"});
        let keys = |key: &Value| json!({"keys": [key]});

        for (case, replaced) in [("modulus", other_modulus), ("type", other_type)] {
            let (listener, mut provider) = silent_provider();
            provider.client_id = "iggy".to_owned();
            let issuer = provider.issuer.clone();
            let endpoints = endpoints(&json!({"jwks_uri": format!("{issuer}/jwks")}));
            let expiry = jsonwebtoken::get_current_timestamp() + 60;
            let mut header = Header::new(Algorithm::RS256);
            header.kid = Some(KEY_ID.to_owned());
            let id_token = encode(
                &header,
                &json!({"iss": issuer, "aud": "iggy", "sub": "1", "exp": expiry, "nonce": NONCE}),
                &signing_key,
            )
            .unwrap();
            answer_with(listener, vec![keys(&replaced), keys(&current)]);
            let verify = || provider.verify_id_token(&endpoints, &id_token, NONCE);

            // The keys were read a moment ago, so they are not read again yet.
            for _ in 0..2 {
                assert_eq!(verify().await, Err(SignInError::InvalidIdToken), "{case}");
            }
            endpoints.jwks.end_refresh_window();
            // The second one would wait for an answer if it read them again.
            for _ in 0..2 {
                assert!(verify().await.is_ok(), "{case}");
            }
        }
    }

    #[compio::test]
    async fn given_newer_document_with_an_unusable_endpoint_when_refreshing_should_keep_the_old() {
        let (old, current) = refreshed_with(&json!({"authorization_endpoint": "https://"})).await;
        assert!(Arc::ptr_eq(&old, &current));
    }

    #[compio::test]
    async fn given_abandoned_first_read_when_the_next_sign_in_takes_over_should_keep_its_deadline()
    {
        const LIMIT: Duration = Duration::from_secs(2);
        let (_listener, provider) = silent_provider();
        let abandoned = provider.discovery_read.lock().await;
        let started = Instant::now();
        let known = Discovery::default();
        let (waiting, ()) = futures::join!(provider.refresh(&known, LIMIT), async {
            compio::time::sleep(LIMIT.mul_f32(0.9)).await;
            drop(abandoned);
        });
        assert!(matches!(waiting, Err(SignInError::ProviderUnavailable)));
        let waited = started.elapsed();
        assert!(waited < LIMIT.mul_f32(1.5), "{waited:?}");
    }

    #[compio::test]
    async fn given_old_document_when_one_sign_in_refreshes_it_should_not_hold_up_the_others() {
        let (_listener, provider) = silent_provider();
        for refresh_failed in [false, true] {
            provider.discovery.store(Arc::new(Discovery {
                endpoints: Some(Arc::new(endpoints(&json!({})))),
                read_at: None,
                refresh_failed,
            }));
            let mut refreshing = pin!(provider.endpoints());
            assert!(poll!(refreshing.as_mut()).is_pending());
            for _ in 0..2 {
                let other = poll!(pin!(provider.endpoints()));
                assert!(matches!(other, Poll::Ready(Ok(_))), "{other:?}");
            }
        }
    }

    #[compio::test]
    async fn given_no_document_when_several_sign_ins_wait_should_share_the_first_read() {
        let (_listener, provider) = silent_provider();
        let reading = provider.discovery_read.lock().await;
        let mut first = pin!(provider.endpoints());
        let mut second = pin!(provider.endpoints());
        assert!(poll!(first.as_mut()).is_pending());
        assert!(poll!(second.as_mut()).is_pending());

        provider.discovery.store(Arc::new(Discovery {
            endpoints: Some(Arc::new(endpoints(&json!({})))),
            read_at: Some(Instant::now()),
            refresh_failed: false,
        }));
        drop(reading);
        // Neither asks the provider, which would never answer.
        for waiting in [first, second] {
            assert!(waiting.await.is_ok());
        }
    }

    #[test]
    fn given_rfc_7636_verifier_when_hashing_should_match_its_challenge() {
        assert_eq!(
            pkce_challenge("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"),
            "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
        );
    }

    #[test]
    fn given_reserved_characters_when_encoding_credentials_should_escape_them() {
        assert_eq!(form_encode("aZ9-._~"), "aZ9-._~");
        assert_eq!(form_encode("a:b%c d+é"), "a%3Ab%25c%20d%2B%C3%A9");
    }

    #[test]
    fn given_supported_methods_when_choosing_client_auth_should_prefer_basic() {
        let auth = |methods: Value, has_secret| {
            endpoints(&json!({"token_endpoint_auth_methods_supported": methods}))
                .client_auth(has_secret)
        };
        assert_eq!(auth(json!(null), true), Ok(ClientAuth::Basic));
        assert_eq!(
            auth(json!(["client_secret_post", "client_secret_basic"]), true),
            Ok(ClientAuth::Basic)
        );
        assert_eq!(
            auth(json!(["private_key_jwt", "client_secret_post"]), true),
            Ok(ClientAuth::Post)
        );
        assert_eq!(
            auth(json!(["private_key_jwt"]), true),
            Err(SignInError::ProviderUnavailable)
        );
        assert_eq!(
            auth(json!(["client_secret_basic"]), false),
            Ok(ClientAuth::Public)
        );
    }

    #[test]
    fn given_discovery_document_when_checking_should_refuse_another_issuer_or_unusable_endpoint() {
        let issuer = "https://idp.example.com";
        assert_eq!(endpoints(&json!({})).check(issuer), Ok(()));
        for refused in [
            json!({"issuer": "https://idp.example.com/"}),
            json!({"token_endpoint": "http://idp.example.com/token"}),
            json!({"userinfo_endpoint": "http://idp.example.com/me"}),
            json!({"authorization_endpoint": "https://"}),
            json!({"jwks_uri": "/jwks"}),
            json!({"token_endpoint": ""}),
        ] {
            assert_eq!(
                endpoints(&refused).check(issuer),
                Err(SignInError::ProviderUnavailable),
                "{refused}"
            );
        }
        let plain = "http://idp.example.com";
        let mixed = endpoints(&json!({"issuer": plain, "token_endpoint": "http://idp/token"}));
        assert_eq!(mixed.check(plain), Ok(()));
        let other_scheme = endpoints(&json!({"issuer": plain, "jwks_uri": "ftp://idp/jwks"}));
        assert_eq!(
            other_scheme.check(plain),
            Err(SignInError::ProviderUnavailable)
        );
    }

    #[test]
    fn given_audiences_when_checking_the_party_should_need_azp_for_several() {
        let authorized = |value: Value| is_authorized_party(&claims(value), "iggy");
        assert!(authorized(json!({"aud": "iggy"})));
        assert!(authorized(json!({"aud": ["iggy"]})));
        assert!(authorized(json!({"aud": ["iggy", "other"], "azp": "iggy"})));
        assert!(!authorized(json!({"aud": ["iggy", "other"]})));
        assert!(!authorized(json!({"aud": "iggy", "azp": "other"})));
        assert!(!authorized(json!({"aud": "iggy", "azp": 1})));
    }

    #[test]
    fn given_provider_text_when_naming_the_error_should_keep_only_known_codes() {
        assert_eq!(
            body_error_code(br#"{"error":"invalid_grant"}"#),
            "invalid_grant"
        );
        assert_eq!(
            body_error_code(br#"{"error":"secret-in-an-error"}"#),
            "unrecognized"
        );
        assert_eq!(body_error_code(b"<html>"), "none");
    }
}
