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

//! Single sign-on of the web UI against a fake OIDC provider.
//!
//! [`FakeProvider`] checks what a real one checks at its token endpoint (the
//! client credentials, the redirect URL, the PKCE verifier and that a code is
//! used once), so a sign-in only succeeds when the server sends all of it.
//! [`Browser`] keeps the cookies by hand and follows no redirect, so a test can
//! send each step to another node or leave a cookie out.

use std::collections::HashMap;
use std::io::Write as _;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aws_lc_rs::digest::{SHA256, digest};
use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use iggy::prelude::{
    DEFAULT_ROOT_USERNAME, Identifier, IggyClient, UserClient, UserCreateOptions, UserStatus,
};
use integration::harness::{TestHarness, TestServerConfig, USER_PASSWORD, create_user};
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use reqwest::header::{COOKIE, LOCATION, ORIGIN, SET_COOKIE};
use reqwest::redirect::Policy;
use reqwest::{Client, Response, StatusCode, Url};
use serde_json::{Value, json};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

/// The server only compares this with the `Origin` header and builds URLs from
/// it, so it need not be the address the test connects to.
const PUBLIC_URL: &str = "http://iggy.example.com";
const CLIENT_ID: &str = "iggy-web-ui";
/// The reserved characters check that the server encodes the Basic
/// credentials.
const CLIENT_SECRET: &str = "s3cret:with%reserved+chars";
const KEY_ID: &str = "iggy-jwt-key-1";
const PRIVATE_KEY: &[u8] = include_bytes!("../../../certs/iggy_key.pem");
const JWKS: &str = include_str!("a2a_jwt/wiremock/__files/jwks.json");
const USER: &str = "ana@acme.com";
const ACCESS_TOKEN: &str = "provider-access-token";
const UI_SSO_PATH: &str = "/ui/auth/sso";
/// The state of the sign-in follows.
const LOGIN_COOKIE: &str = "iggy_oidc_login_";
/// The ID of the finished sign-in follows.
const SESSION_COOKIE: &str = "iggy_oidc_session_";
const APPLY_BUDGET: Duration = Duration::from_secs(20);
const LOG_BUDGET: Duration = Duration::from_secs(10);

/// How the provider signs the next ID token.
#[derive(Clone, Copy)]
enum Signature {
    Valid,
    Tampered,
    /// An HMAC with the client secret, which must not pass for a signature.
    Hmac,
    UnknownKey,
}

/// What the provider remembers about a code until it is exchanged.
struct Grant {
    challenge: String,
    redirect_uri: String,
    id_token: String,
}

#[derive(Default)]
struct Grants(Mutex<HashMap<String, Grant>>);

struct FakeProvider {
    server: MockServer,
    grants: Arc<Grants>,
}

struct TokenEndpoint(Arc<Grants>);

struct Browser {
    http: Client,
    /// What the names of the cookies start with.
    cookie_prefix: &'static str,
}

/// A sign-in between the redirect to the provider and the callback.
struct PendingLogin {
    /// The value of its cookie.
    cookie: String,
    /// The query of the authorization request.
    request: HashMap<String, String>,
}

/// A finished sign-in that the UI has not collected yet.
#[derive(Clone)]
struct Session {
    /// The ID in the redirect to the UI.
    attempt: String,
    /// The value of its cookie.
    cookie: String,
}

impl Session {
    fn cookie_name(&self) -> String {
        format!("{SESSION_COOKIE}{}", self.attempt)
    }
}

impl PendingLogin {
    fn cookie_name(&self) -> String {
        format!("{LOGIN_COOKIE}{}", self.request["state"])
    }
}

impl Respond for TokenEndpoint {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let form = query_of(&format!("?{}", String::from_utf8_lossy(&request.body)));
        let refuse = |error: &str| {
            ResponseTemplate::new(400).set_body_json(json!({
                "error": error,
                "error_description": "text-of-the-provider",
            }))
        };
        // The Basic credentials are form encoded before base64 (RFC 6749 2.3.1).
        let expected = STANDARD.encode(format!("{CLIENT_ID}:s3cret%3Awith%25reserved%2Bchars"));
        let authorization = request
            .headers
            .get("authorization")
            .and_then(|value| value.to_str().ok());
        if authorization != Some(format!("Basic {expected}").as_str()) {
            return refuse("invalid_client");
        }
        let grant = form
            .get("code")
            .and_then(|code| self.0.0.lock().unwrap().remove(code));
        let Some(grant) = grant else {
            return refuse("invalid_grant");
        };
        let challenge = form
            .get("code_verifier")
            .map(|verifier| URL_SAFE_NO_PAD.encode(digest(&SHA256, verifier.as_bytes())));
        if form.get("grant_type").map(String::as_str) != Some("authorization_code")
            || form.get("redirect_uri") != Some(&grant.redirect_uri)
            || challenge.as_ref() != Some(&grant.challenge)
        {
            return refuse("invalid_grant");
        }
        ResponseTemplate::new(200).set_body_json(json!({
            "access_token": ACCESS_TOKEN,
            "token_type": "Bearer",
            "id_token": grant.id_token,
        }))
    }
}

impl FakeProvider {
    async fn start() -> Self {
        let server = MockServer::start().await;
        let grants = Arc::<Grants>::default();
        let issuer = server.uri();
        let discovery = json!({
            "issuer": issuer,
            "authorization_endpoint": format!("{issuer}/authorize?tenant=main"),
            "token_endpoint": format!("{issuer}/token"),
            "jwks_uri": format!("{issuer}/jwks"),
            "userinfo_endpoint": format!("{issuer}/userinfo"),
        });
        // A key type that the server cannot use must not hide the others.
        let mut jwks: Value = serde_json::from_str(JWKS).unwrap();
        jwks["keys"].as_array_mut().unwrap().insert(
            0,
            json!({"kty": "OKP", "kid": "ed", "crv": "Ed25519", "x": "AA"}),
        );

        for (route, body) in [
            ("/.well-known/openid-configuration", discovery),
            ("/jwks", jwks),
        ] {
            Mock::given(method("GET"))
                .and(path(route))
                .respond_with(ResponseTemplate::new(200).set_body_json(body))
                .mount(&server)
                .await;
        }
        Mock::given(method("POST"))
            .and(path("/token"))
            .respond_with(TokenEndpoint(Arc::clone(&grants)))
            .mount(&server)
            .await;
        Self { server, grants }
    }

    async fn serve_userinfo(&self, claims: Value) {
        Mock::given(method("GET"))
            .and(path("/userinfo"))
            .and(wiremock::matchers::bearer_token(ACCESS_TOKEN))
            .respond_with(ResponseTemplate::new(200).set_body_json(claims))
            .mount(&self.server)
            .await;
    }

    async fn calls_to(&self, route: &str) -> usize {
        let requests = self.server.received_requests().await.unwrap();
        requests
            .iter()
            .filter(|request| request.url.path() == route)
            .count()
    }

    /// The user signs in at the provider: remember a code for an ID token with
    /// the usual claims, changed by `changes`. A `null` removes a claim.
    fn grant(&self, login: &PendingLogin, changes: &Value, signature: Signature) -> String {
        let now = now_secs();
        let mut claims = json!({
            "iss": self.server.uri(),
            "aud": CLIENT_ID,
            "sub": "user-1",
            "iat": now,
            "exp": now + 300,
            "nonce": login.request["nonce"],
            "email": USER,
            "email_verified": true,
        });
        for (claim, value) in changes.as_object().unwrap() {
            if value.is_null() {
                claims.as_object_mut().unwrap().remove(claim);
            } else {
                claims[claim] = value.clone();
            }
        }
        let code = format!("code-{}", uuid::Uuid::now_v7());
        let grant = Grant {
            challenge: login.request["code_challenge"].clone(),
            redirect_uri: login.request["redirect_uri"].clone(),
            id_token: sign(&claims, signature),
        };
        self.grants.0.lock().unwrap().insert(code.clone(), grant);
        code
    }
}

impl Browser {
    fn new() -> Self {
        Self {
            http: Client::builder().redirect(Policy::none()).build().unwrap(),
            cookie_prefix: "",
        }
    }

    /// For a server whose `public_url` uses https. The test still connects over
    /// plain HTTP, as a proxy that ends TLS does.
    fn behind_https() -> Self {
        Self {
            cookie_prefix: "__Host-",
            ..Self::new()
        }
    }

    fn cookie(&self, response: &Response, name: &str) -> Option<String> {
        cookie(response, &format!("{}{name}", self.cookie_prefix))
    }

    async fn start_login(&self, server: SocketAddr) -> PendingLogin {
        let response = self
            .http
            .get(format!("http://{server}/auth/login"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SEE_OTHER);
        assert_no_cluster_state(&response);
        let mut login = PendingLogin {
            cookie: String::new(),
            request: query_of(location(&response)),
        };
        login.cookie = self
            .cookie(&response, &login.cookie_name())
            .expect("a login cookie");
        login
    }

    /// `logins` are the sign-ins whose cookies the browser still has.
    async fn callback(
        &self,
        server: SocketAddr,
        logins: &[&PendingLogin],
        query: &str,
    ) -> Response {
        let mut request = self
            .http
            .get(format!("http://{server}/auth/callback?{query}"));
        if !logins.is_empty() {
            let cookies: Vec<String> = logins
                .iter()
                .map(|login| {
                    let name = login.cookie_name();
                    format!("{}{name}={}", self.cookie_prefix, login.cookie)
                })
                .collect();
            request = request.header(COOKIE, cookies.join("; "));
        }
        let response = request.send().await.unwrap();
        assert_no_cluster_state(&response);
        response
    }

    /// Finish `login` with `code`, as the redirect of the provider does. The
    /// extra parameters are ones that real providers add.
    async fn finish_login(&self, server: SocketAddr, login: &PendingLogin, code: &str) -> Response {
        let query = format!(
            "code={code}&state={}&session_state=x",
            login.request["state"]
        );
        self.callback(server, &[login], &query).await
    }

    /// The session that a successful callback leaves in the browser.
    fn session(&self, response: &Response) -> Session {
        let mut session = Session {
            attempt: finished_attempt(response),
            cookie: String::new(),
        };
        session.cookie = self
            .cookie(response, &session.cookie_name())
            .expect("a session cookie");
        session
    }

    /// Ask for the session `attempt`. `sessions` are the ones whose cookies the
    /// browser still has.
    async fn take_session(
        &self,
        server: SocketAddr,
        sessions: &[&Session],
        attempt: &str,
        origin: &str,
    ) -> Response {
        let mut cookies = vec!["other=1".to_owned()];
        cookies.extend(sessions.iter().map(|session| {
            let name = session.cookie_name();
            format!("{}{name}={}", self.cookie_prefix, session.cookie)
        }));
        self.http
            .post(format!("http://{server}/auth/session?attempt={attempt}"))
            .header(ORIGIN, origin)
            .header(COOKIE, cookies.join("; "))
            .send()
            .await
            .unwrap()
    }

    async fn get(&self, server: SocketAddr, route: &str, token: &str) -> Response {
        self.http
            .get(format!("http://{server}{route}"))
            .bearer_auth(token)
            .send()
            .await
            .unwrap()
    }

    async fn post_json(&self, server: SocketAddr, route: &str, body: &Value) -> Response {
        self.http
            .post(format!("http://{server}{route}"))
            .json(body)
            .send()
            .await
            .unwrap()
    }
}

fn sign(claims: &Value, signature: Signature) -> String {
    let (algorithm, key, key_id) = match signature {
        Signature::Valid | Signature::Tampered => (
            Algorithm::RS256,
            EncodingKey::from_rsa_pem(PRIVATE_KEY),
            KEY_ID,
        ),
        Signature::UnknownKey => (
            Algorithm::RS256,
            EncodingKey::from_rsa_pem(PRIVATE_KEY),
            "unknown",
        ),
        Signature::Hmac => (
            Algorithm::HS256,
            EncodingKey::from_secret(CLIENT_SECRET.as_bytes()),
            KEY_ID,
        ),
    };
    let mut header = Header::new(algorithm);
    header.kid = Some(key_id.to_owned());
    let token = encode(&header, claims, &key.unwrap()).unwrap();
    if !matches!(signature, Signature::Tampered) {
        return token;
    }
    // Another valid signature, over other claims.
    let other = encode(
        &header,
        &json!({"sub": "other"}),
        &EncodingKey::from_rsa_pem(PRIVATE_KEY).unwrap(),
    )
    .unwrap();
    let (signed, _) = token.rsplit_once('.').unwrap();
    let (_, other_signature) = other.rsplit_once('.').unwrap();
    format!("{signed}.{other_signature}")
}

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn query_of(url: &str) -> HashMap<String, String> {
    let base = Url::parse("http://base").unwrap();
    base.join(url).unwrap().query_pairs().into_owned().collect()
}

fn location(response: &Response) -> &str {
    response.headers()[LOCATION].to_str().unwrap()
}

/// The ID that a successful callback gives the UI.
fn finished_attempt(response: &Response) -> String {
    let location = location(response);
    location
        .strip_prefix(&format!("{UI_SSO_PATH}?attempt="))
        .unwrap_or_else(|| panic!("the sign-in ended at {location}"))
        .to_owned()
}

fn set_cookie<'a>(response: &'a Response, name: &str) -> Option<&'a str> {
    response
        .headers()
        .get_all(SET_COOKIE)
        .iter()
        .map(|value| value.to_str().unwrap())
        .find(|value| value.starts_with(&format!("{name}=")))
}

/// The value of a cookie that the response sets, `None` when it clears it.
fn cookie(response: &Response, name: &str) -> Option<String> {
    let (pair, _) = set_cookie(response, name)?.split_once(';').unwrap();
    let (_, value) = pair.split_once('=').unwrap();
    (!value.is_empty()).then(|| value.to_owned())
}

/// The browser holds no credential yet when it gets these redirects.
fn assert_no_cluster_state(response: &Response) {
    for header in ["iggy-view", "iggy-applied-op"] {
        assert!(
            !response.headers().contains_key(header),
            "{header} reached a caller without credentials"
        );
    }
}

fn assert_refused(response: &Response, code: &str, case: &str) {
    assert_eq!(response.status(), StatusCode::SEE_OTHER, "{case}");
    assert_eq!(
        location(response),
        format!("/ui/auth/sign-in?error={code}"),
        "{case}"
    );
    let sets_session = response
        .headers()
        .get_all(SET_COOKIE)
        .iter()
        .any(|value| value.to_str().unwrap().contains(SESSION_COOKIE));
    assert!(!sets_session, "{case}");
}

/// Neither the log nor the written config may hold a credential, or any text
/// that the provider sent with an error.
fn assert_secrets_stay_out_of_logs(harness: &TestHarness, secrets: &[(&str, &str)]) {
    let (stdout, stderr) = harness.server().collect_logs();
    let written = std::fs::read_to_string(
        harness
            .server()
            .data_path()
            .join("runtime/current_config.toml"),
    )
    .unwrap();
    assert!(
        written.contains(CLIENT_ID),
        "the section is in the written config"
    );
    let fixed = [
        ("client secret", CLIENT_SECRET),
        ("encoded client secret", "s3cret%3Awith%25reserved%2Bchars"),
        ("provider access token", ACCESS_TOKEN),
        ("error text of the provider", "text-of-the-provider"),
    ];
    for (name, secret) in fixed.iter().chain(secrets) {
        for (place, text) in [
            ("stdout", &stdout),
            ("stderr", &stderr),
            ("config", &written),
        ] {
            assert!(!text.contains(secret), "{name} is in {place}");
        }
    }
}

/// The log of the server once it holds every marker. The server writes its log
/// in the background, so a line can arrive after the response.
async fn wait_for_log(harness: &TestHarness, markers: &[&str]) -> String {
    tokio::time::timeout(LOG_BUDGET, async {
        loop {
            let log = harness.server().stdout_plain();
            if markers.iter().all(|marker| log.contains(marker)) {
                return log;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the log must hold {markers:?} within {LOG_BUDGET:?}"))
}

fn oidc_envs(issuer: &str) -> HashMap<String, String> {
    [
        ("IGGY_HTTP_WEB_UI", "true"),
        ("IGGY_HTTP_OIDC_ENABLED", "true"),
        ("IGGY_HTTP_OIDC_DISPLAY_NAME", "Fake"),
        ("IGGY_HTTP_OIDC_ISSUER", issuer),
        ("IGGY_HTTP_OIDC_CLIENT_ID", CLIENT_ID),
        ("IGGY_HTTP_OIDC_CLIENT_SECRET", CLIENT_SECRET),
        ("IGGY_HTTP_OIDC_PUBLIC_URL", PUBLIC_URL),
    ]
    .map(|(key, value)| (key.to_owned(), value.to_owned()))
    .into()
}

async fn start_nodes(envs: HashMap<String, String>, nodes: usize) -> TestHarness {
    let mut harness = TestHarness::builder()
        .server(TestServerConfig::builder().extra_envs(envs).build())
        .cluster_nodes(nodes)
        .build()
        .expect("build harness");
    harness.start().await.expect("start servers");
    harness
}

async fn start_server(provider: &FakeProvider) -> (TestHarness, SocketAddr, IggyClient) {
    let harness = start_nodes(oidc_envs(&provider.server.uri()), 1).await;
    let address = harness.server().http_addr().expect("an HTTP address");
    let root = harness.tcp_root_client().await.expect("root client");
    (harness, address, root)
}

/// Sign in with the usual claims and return the token that the UI gets.
async fn sign_in(provider: &FakeProvider, browser: &Browser, server: SocketAddr) -> String {
    let login = browser.start_login(server).await;
    let code = provider.grant(&login, &json!({}), Signature::Valid);
    let response = browser.finish_login(server, &login, &code).await;
    let session = browser.session(&response);
    let response = browser
        .take_session(server, &[&session], &session.attempt, PUBLIC_URL)
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let identity: Value = response.json().await.unwrap();
    identity["access_token"]["token"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[tokio::test]
async fn given_verified_user_when_signing_in_should_hand_the_ui_a_token_without_refresh() {
    let provider = FakeProvider::start().await;
    let (harness, server, root) = start_server(&provider).await;
    create_user(&root, USER).await;
    let browser = Browser::new();

    let login = browser.start_login(server).await;
    let request = &login.request;
    assert_eq!(request["tenant"], "main", "keeps the query of the endpoint");
    assert_eq!(request["response_type"], "code");
    assert_eq!(request["client_id"], CLIENT_ID);
    assert_eq!(
        request["redirect_uri"],
        format!("{PUBLIC_URL}/auth/callback")
    );
    assert_eq!(request["scope"], "openid email profile");
    assert_eq!(request["code_challenge_method"], "S256");

    let code = provider.grant(&login, &json!({}), Signature::Valid);
    let response = browser.finish_login(server, &login, &code).await;
    assert_eq!(response.status(), StatusCode::SEE_OTHER);
    let session = browser.session(&response);
    assert_eq!(response.headers()["cache-control"], "no-store");
    assert_eq!(response.headers()["referrer-policy"], "no-referrer");
    assert!(
        set_cookie(&response, &login.cookie_name())
            .unwrap()
            .contains("Max-Age=0"),
        "the attempt is used"
    );
    let set_session = set_cookie(&response, &session.cookie_name()).unwrap();
    assert!(
        set_session.ends_with("; Path=/auth/session; Max-Age=60; HttpOnly; SameSite=Strict"),
        "unexpected session cookie attributes"
    );

    let response = browser
        .take_session(server, &[&session], &session.attempt, PUBLIC_URL)
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["cache-control"], "no-store");
    assert!(
        set_cookie(&response, &session.cookie_name())
            .unwrap()
            .contains("Max-Age=0")
    );
    let identity: Value = response.json().await.unwrap();
    let user = root
        .get_user(&Identifier::named(USER).unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(identity["user_id"], user.id);
    assert!(identity["access_token"]["expiry"].as_u64().unwrap() > now_secs());
    let token = identity["access_token"]["token"].as_str().unwrap();

    let me: Value = browser
        .get(server, "/users/me", token)
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(me["username"], USER);
    let refresh = browser
        .post_json(server, "/users/refresh-token", &json!({"token": token}))
        .await;
    assert_eq!(refresh.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        provider.calls_to("/userinfo").await,
        0,
        "nothing was missing"
    );

    // A code is good for one sign-in, and the provider is the one to say so.
    let replay = browser.finish_login(server, &login, &code).await;
    assert_refused(&replay, "provider_rejected", "replayed code");

    let config: Value = browser
        .get(server, "/ui/config.json", "")
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(
        config["oidc"],
        json!({
            "display_name": "Fake",
            "login_url": format!("{PUBLIC_URL}/auth/login"),
        })
    );

    assert_secrets_stay_out_of_logs(
        &harness,
        &[
            ("code", &code),
            ("login cookie", &login.cookie),
            ("iggy token", token),
        ],
    );
}

#[tokio::test]
async fn given_unacceptable_id_token_when_signing_in_should_name_the_reason() {
    let provider = FakeProvider::start().await;
    let (_harness, server, root) = start_server(&provider).await;
    create_user(&root, USER).await;
    let browser = Browser::new();

    let past = now_secs() - 60;
    let invalid = "invalid_id_token";
    let valid = Signature::Valid;
    for (case, changes, signature, code) in [
        ("another nonce", json!({"nonce": "other"}), valid, invalid),
        ("no nonce", json!({"nonce": null}), valid, invalid),
        (
            "another issuer",
            json!({"iss": "https://evil.example"}),
            valid,
            invalid,
        ),
        ("no issuer", json!({"iss": null}), valid, invalid),
        ("another audience", json!({"aud": "other"}), valid, invalid),
        ("no audience", json!({"aud": null}), valid, invalid),
        (
            "shared audience",
            json!({"aud": [CLIENT_ID, "other"]}),
            valid,
            invalid,
        ),
        ("another party", json!({"azp": "other"}), valid, invalid),
        ("expired", json!({"exp": past}), valid, invalid),
        ("no expiry", json!({"exp": null}), valid, invalid),
        (
            "not valid yet",
            json!({"nbf": now_secs() + 600}),
            valid,
            invalid,
        ),
        ("tampered", json!({}), Signature::Tampered, invalid),
        ("HMAC", json!({}), Signature::Hmac, invalid),
        ("unknown key", json!({}), Signature::UnknownKey, invalid),
        (
            "unverified email",
            json!({"email_verified": false}),
            valid,
            "email_not_verified",
        ),
        (
            "long username",
            json!({"email": format!("{}@acme.com", "a".repeat(42))}),
            valid,
            "username_length",
        ),
        (
            "short username",
            json!({"email": "42"}),
            valid,
            "username_length",
        ),
    ] {
        let login = browser.start_login(server).await;
        let grant = provider.grant(&login, &changes, signature);
        let response = browser.finish_login(server, &login, &grant).await;
        assert_refused(&response, code, case);
    }
    // The same setup lets the unchanged token in.
    let _: String = sign_in(&provider, &browser, server).await;
}

#[tokio::test]
async fn given_ineligible_user_when_signing_in_should_refuse_without_saying_why() {
    let provider = FakeProvider::start().await;
    let (_harness, server, root) = start_server(&provider).await;
    let inactive = "inactive@acme.com";
    root.create_user(
        inactive,
        USER_PASSWORD,
        UserStatus::Inactive,
        None,
        &UserCreateOptions::default(),
    )
    .await
    .unwrap();
    let browser = Browser::new();

    for username in ["unknown@acme.com", inactive, DEFAULT_ROOT_USERNAME] {
        let login = browser.start_login(server).await;
        let code = provider.grant(&login, &json!({"email": username}), Signature::Valid);
        let response = browser.finish_login(server, &login, &code).await;
        assert_refused(&response, "user_not_allowed", username);
    }
}

#[tokio::test]
async fn given_foreign_callback_when_received_should_refuse_it_without_asking_the_provider() {
    let provider = FakeProvider::start().await;
    let (_harness, server, root) = start_server(&provider).await;
    create_user(&root, USER).await;
    let browser = Browser::new();

    let login = browser.start_login(server).await;
    let other = browser.start_login(server).await;
    let code = provider.grant(&login, &json!({}), Signature::Valid);
    let state = &login.request["state"];
    let own = [&login];
    let foreign = [&other];
    for (case, cookies, query, error) in [
        (
            "no cookie",
            &[][..],
            format!("code={code}&state={state}"),
            "login_expired",
        ),
        (
            "cookie of another sign-in",
            &foreign,
            format!("code={code}&state={state}"),
            "login_expired",
        ),
        (
            "another state",
            &own,
            format!("code={code}&state=other"),
            "login_expired",
        ),
        ("no state", &own, format!("code={code}"), "login_expired"),
        (
            "state twice",
            &own,
            format!("code={code}&state={state}&state={state}"),
            "login_expired",
        ),
        (
            "no code",
            &own,
            format!("state={state}"),
            "provider_rejected",
        ),
        (
            "denied",
            &own,
            format!("error=access_denied&state={state}"),
            "provider_denied",
        ),
        (
            "other error",
            &own,
            format!("error=%3Cscript%3E&state={state}"),
            "provider_rejected",
        ),
        (
            "provider overloaded",
            &own,
            format!("error=temporarily_unavailable&state={state}"),
            "provider_unavailable",
        ),
        (
            "provider broken",
            &own,
            format!("error=server_error&state={state}"),
            "provider_unavailable",
        ),
    ] {
        let response = browser.callback(server, cookies, &query).await;
        assert_refused(&response, error, case);
        // Only a callback of this sign-in may use it up.
        assert_eq!(
            set_cookie(&response, &login.cookie_name()).is_some(),
            error != "login_expired",
            "{case}"
        );
    }
    assert_eq!(
        provider.calls_to("/token").await,
        0,
        "no refused callback may reach the provider"
    );

    let response = browser.finish_login(server, &login, &code).await;
    // The code was never used.
    let _: String = finished_attempt(&response);
}

#[tokio::test]
async fn given_sign_ins_in_two_tabs_when_both_finish_first_should_give_each_its_own_session() {
    let provider = FakeProvider::start().await;
    let (_harness, server, root) = start_server(&provider).await;
    create_user(&root, USER).await;
    let browser = Browser::new();

    let older = browser.start_login(server).await;
    let newer = browser.start_login(server).await;
    let mut cookies = vec![&older, &newer];
    let mut sessions = Vec::new();
    for login in [&older, &newer] {
        let code = provider.grant(login, &json!({}), Signature::Valid);
        let query = format!("code={code}&state={}", login.request["state"]);
        let response = browser.callback(server, &cookies, &query).await;
        sessions.push(browser.session(&response));
        // Drop what the server cleared, as the browser does.
        cookies.retain(|login| set_cookie(&response, &login.cookie_name()).is_none());
    }
    assert!(cookies.is_empty(), "each callback clears its own cookie");

    let [first, second] = &sessions[..] else {
        panic!("two sessions");
    };
    // Each tab collects after both callbacks, while the browser has both cookies.
    for (own, other) in [(first, second), (second, first)] {
        let response = browser
            .take_session(server, &[first, second], &own.attempt, PUBLIC_URL)
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(set_cookie(&response, &own.cookie_name()).is_some());
        assert!(set_cookie(&response, &other.cookie_name()).is_none());
        let identity: Value = response.json().await.unwrap();
        assert_eq!(identity["access_token"]["token"], own.cookie);
    }
}

#[tokio::test]
async fn given_foreign_session_request_when_received_should_refuse_it() {
    let provider = FakeProvider::start().await;
    let (harness, server, root) = start_server(&provider).await;
    create_user(&root, USER).await;
    let browser = Browser::new();

    let login = browser.start_login(server).await;
    let code = provider.grant(&login, &json!({}), Signature::Valid);
    let response = browser.finish_login(server, &login, &code).await;
    let session = browser.session(&response);
    let password_login = browser
        .post_json(
            server,
            "/users/login",
            &json!({"username": USER, "password": USER_PASSWORD}),
        )
        .await;
    assert_eq!(
        password_login.status(),
        StatusCode::OK,
        "passwords keep working"
    );
    let identity: Value = password_login.json().await.unwrap();
    let password_token = identity["access_token"]["token"].as_str().unwrap();

    let with_cookie = |cookie: &str| Session {
        cookie: cookie.to_owned(),
        ..session.clone()
    };
    let another = Session {
        attempt: "abcdefgh12345678".to_owned(),
        ..session.clone()
    };
    let evil = "http://evil.example.com";
    let refused = StatusCode::UNAUTHORIZED;
    for (case, cookie, origin, status) in [
        ("no cookie", None, PUBLIC_URL, refused),
        ("another sign-in", Some(&another), PUBLIC_URL, refused),
        ("not a token", Some(&with_cookie("x")), PUBLIC_URL, refused),
        (
            "password token",
            Some(&with_cookie(password_token)),
            PUBLIC_URL,
            refused,
        ),
        (
            "another origin",
            Some(&session),
            evil,
            StatusCode::FORBIDDEN,
        ),
        ("the UI", Some(&session), PUBLIC_URL, StatusCode::OK),
    ] {
        let cookies: Vec<&Session> = cookie.into_iter().collect();
        let response = browser
            .take_session(server, &cookies, &session.attempt, origin)
            .await;
        assert_eq!(response.status(), status, "{case}");
    }
    let response = browser
        .take_session(server, &[&session], "", PUBLIC_URL)
        .await;
    assert_eq!(response.status(), refused, "no ID");
    let log = wait_for_log(&harness, &["compare the JWT keys"]).await;
    let warnings = log
        .lines()
        .filter(|line| line.contains("WARN") && line.contains("compare the JWT keys"))
        .count();
    assert_eq!(warnings, 1, "one warning for both refused cookies");
}

#[tokio::test]
async fn given_required_claims_when_signing_in_should_read_userinfo_only_for_missing_ones() {
    let provider = FakeProvider::start().await;
    let mut config = tempfile::NamedTempFile::with_suffix(".toml").unwrap();
    write!(
        config,
        "[http.oidc.required_claims]\nhd = \"acme.com\"\ngroups = \"iggy\"\n"
    )
    .unwrap();
    let mut envs = oidc_envs(&provider.server.uri());
    envs.insert(
        "IGGY_CONFIG_PATH".to_owned(),
        config.path().display().to_string(),
    );
    let harness = start_nodes(envs, 1).await;
    let server = harness.server().http_addr().unwrap();
    create_user(&harness.tcp_root_client().await.unwrap(), USER).await;
    let browser = Browser::new();
    let finish = async |changes: Value| {
        let login = browser.start_login(server).await;
        let code = provider.grant(&login, &changes, Signature::Valid);
        browser.finish_login(server, &login, &code).await
    };

    let response = finish(json!({"hd": "acme.com", "groups": ["dev", "iggy"]})).await;
    let _: String = finished_attempt(&response);
    let response = finish(json!({"hd": "evil.com", "groups": ["iggy"]})).await;
    assert_refused(&response, "claim_not_allowed", "another value");
    assert_eq!(provider.calls_to("/userinfo").await, 0);

    // The endpoint is not mounted yet, so it answers 404.
    let response = finish(json!({"hd": "acme.com"})).await;
    assert_refused(&response, "provider_rejected", "no userinfo");

    provider
        .serve_userinfo(
            json!({"sub": "user-1", "email": USER, "email_verified": true, "groups": ["iggy"]}),
        )
        .await;
    let response = finish(json!({"hd": "acme.com", "email": null, "email_verified": null})).await;
    // UserInfo holds the missing claims.
    let _: String = finished_attempt(&response);
    let response = finish(json!({"groups": ["iggy"]})).await;
    assert_refused(&response, "claim_not_allowed", "missing in both");
    let response = finish(json!({"hd": "acme.com", "sub": "user-2"})).await;
    assert_refused(&response, "invalid_id_token", "userinfo of another user");
}

#[tokio::test]
async fn given_https_public_url_when_signing_in_should_only_take_cookies_of_the_host() {
    const ORIGIN: &str = "https://iggy.example.com";
    let provider = FakeProvider::start().await;
    let mut envs = oidc_envs(&provider.server.uri());
    envs.insert("IGGY_HTTP_OIDC_PUBLIC_URL".to_owned(), ORIGIN.to_owned());
    let harness = start_nodes(envs, 1).await;
    let server = harness.server().http_addr().unwrap();
    create_user(&harness.tcp_root_client().await.unwrap(), USER).await;
    let browser = Browser::behind_https();

    let login = browser.start_login(server).await;
    let code = provider.grant(&login, &json!({}), Signature::Valid);
    // A sibling subdomain can plant any cookie but one with the prefix.
    let planted = Browser::new().finish_login(server, &login, &code).await;
    assert_refused(&planted, "login_expired", "planted login cookie");

    let response = browser.finish_login(server, &login, &code).await;
    let session = browser.session(&response);
    let planted = Browser::new()
        .take_session(server, &[&session], &session.attempt, ORIGIN)
        .await;
    assert_eq!(planted.status(), StatusCode::UNAUTHORIZED);
    let response = browser
        .take_session(server, &[&session], &session.attempt, ORIGIN)
        .await;
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn given_failing_key_endpoint_when_signing_in_again_should_keep_blaming_the_provider() {
    let provider = FakeProvider::start().await;
    Mock::given(method("GET"))
        .and(path("/jwks"))
        .respond_with(ResponseTemplate::new(503).set_body_string("<html>"))
        .with_priority(1)
        .mount(&provider.server)
        .await;
    let (harness, server, root) = start_server(&provider).await;
    create_user(&root, USER).await;
    let browser = Browser::new();

    for case in ["first sign-in", "sign-in inside the retry window"] {
        let login = browser.start_login(server).await;
        let code = provider.grant(&login, &json!({}), Signature::Valid);
        let response = browser.finish_login(server, &login, &code).await;
        assert_refused(&response, "provider_unavailable", case);
    }
    assert_eq!(provider.calls_to("/jwks").await, 1, "one fetch per window");
    wait_for_log(&harness, &["the key endpoint answered HTTP 503"]).await;
}

#[tokio::test]
async fn given_callbacks_with_invented_codes_when_another_call_fails_should_still_warn_about_it() {
    let provider = FakeProvider::start().await;
    let (harness, server, root) = start_server(&provider).await;
    create_user(&root, USER).await;
    let browser = Browser::new();

    for _ in 0..5 {
        let login = browser.start_login(server).await;
        let response = browser.finish_login(server, &login, "invented").await;
        assert_refused(&response, "provider_rejected", "invented code");
    }
    // The ID token lacks the email, and the UserInfo endpoint answers 404.
    let login = browser.start_login(server).await;
    let code = provider.grant(&login, &json!({"email": null}), Signature::Valid);
    let response = browser.finish_login(server, &login, &code).await;
    assert_refused(&response, "provider_rejected", "no userinfo");

    let log = wait_for_log(&harness, &["call=\"code exchange\"", "call=\"userinfo\""]).await;
    let warnings = |call: &str| {
        log.lines()
            .filter(|line| line.contains("WARN") && line.contains(&format!("call=\"{call}\"")))
            .count()
    };
    assert_eq!(warnings("code exchange"), 1, "one warning per interval");
    assert_eq!(warnings("userinfo"), 1, "its own warning");
}

#[tokio::test]
async fn given_slow_discovery_when_several_sign_ins_start_should_share_the_first_read() {
    const DISCOVERY: &str = "/.well-known/openid-configuration";
    let provider = FakeProvider::start().await;
    let issuer = provider.server.uri();
    Mock::given(method("GET"))
        .and(path(DISCOVERY))
        .respond_with(
            ResponseTemplate::new(200)
                .set_delay(Duration::from_secs(1))
                .set_body_json(json!({
                    "issuer": issuer,
                    "authorization_endpoint": format!("{issuer}/authorize"),
                    "token_endpoint": format!("{issuer}/token"),
                    "jwks_uri": format!("{issuer}/jwks"),
                })),
        )
        .with_priority(1)
        .mount(&provider.server)
        .await;
    let (_harness, server, _root) = start_server(&provider).await;
    let browser = Browser::new();

    // Each checks that it was sent to the provider.
    let _: (PendingLogin, PendingLogin, PendingLogin) = tokio::join!(
        browser.start_login(server),
        browser.start_login(server),
        browser.start_login(server)
    );
    assert_eq!(provider.calls_to(DISCOVERY).await, 1);
}

#[tokio::test]
async fn given_unreachable_provider_when_signing_in_should_start_and_keep_password_login() {
    // Bound and dropped, so nothing listens there.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let harness = start_nodes(oidc_envs(&format!("http://127.0.0.1:{port}")), 1).await;
    let server = harness.server().http_addr().unwrap();
    let browser = Browser::new();

    let response = browser.get(server, "/auth/login", "").await;
    assert_refused(&response, "provider_unavailable", "provider down");
    assert!(!response.headers().contains_key(SET_COOKIE));
    harness
        .http_root_client()
        .await
        .expect("password login needs no provider");
}

#[tokio::test]
async fn given_issuer_without_a_matching_document_when_signing_in_should_be_unavailable() {
    let provider = FakeProvider::start().await;
    // No document at that path, then a document that names another issuer.
    for issuer in [
        format!("{}/realms/typo", provider.server.uri()),
        format!("{}/", provider.server.uri()),
    ] {
        let harness = start_nodes(oidc_envs(&issuer), 1).await;
        let server = harness.server().http_addr().unwrap();
        let response = Browser::new().get(server, "/auth/login", "").await;
        assert_refused(&response, "provider_unavailable", &issuer);
    }
}

#[tokio::test]
async fn given_disabled_section_when_requesting_the_routes_should_not_serve_them() {
    let harness = start_nodes(HashMap::new(), 1).await;
    let server = harness.server().http_addr().unwrap();
    let browser = Browser::new();
    for route in ["/auth/login", "/auth/callback"] {
        let response = browser.get(server, route, "").await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{route}");
    }
    let response = browser.take_session(server, &[], "", PUBLIC_URL).await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn given_cluster_when_each_step_reaches_another_node_should_sign_in() {
    let provider = FakeProvider::start().await;
    let mut envs = oidc_envs(&provider.server.uri());
    envs.extend([
        (
            "IGGY_HTTP_JWT_ENCODING_SECRET".to_owned(),
            "0123456789abcdef0123456789abcdef".to_owned(),
        ),
        ("IGGY_SHARDING_CPU_ALLOCATION".to_owned(), "0..1".to_owned()),
    ]);
    let harness = start_nodes(envs, 3).await;
    let nodes = [0, 1, 2].map(|node| harness.node(node).http_addr().unwrap());
    create_user(&harness.tcp_root_client().await.unwrap(), USER).await;
    let browser = Browser::new();
    wait_for_user(&browser, &nodes).await;

    // Each node takes each step once, so one of them serves as a backup in
    // every step.
    for first in 0..nodes.len() {
        let node = |step: usize| nodes[(first + step) % nodes.len()];
        let login = browser.start_login(node(0)).await;
        let code = provider.grant(&login, &json!({}), Signature::Valid);
        let response = browser.finish_login(node(1), &login, &code).await;
        let session = browser.session(&response);
        let response = browser
            .take_session(node(2), &[&session], &session.attempt, PUBLIC_URL)
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        let identity: Value = response.json().await.unwrap();
        let token = identity["access_token"]["token"].as_str().unwrap();
        let me = browser.get(node(0), "/users/me", token).await;
        assert_eq!(me.status(), StatusCode::OK);
    }
}

/// A backup learns of a new user after the create was answered.
async fn wait_for_user(browser: &Browser, nodes: &[SocketAddr]) {
    let credentials = json!({"username": USER, "password": USER_PASSWORD});
    tokio::time::timeout(APPLY_BUDGET, async {
        for &node in nodes {
            while browser
                .post_json(node, "/users/login", &credentials)
                .await
                .status()
                != StatusCode::OK
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    })
    .await
    .expect("every node applies the new user");
}

#[tokio::test]
async fn given_cluster_without_shared_jwt_key_when_starting_should_refuse() {
    let mut harness = TestHarness::builder()
        .server(
            TestServerConfig::builder()
                .extra_envs(oidc_envs("http://127.0.0.1:1"))
                .dump_logs_on_failure(false)
                .build(),
        )
        .cluster_nodes(3)
        .build()
        .expect("build harness");
    harness
        .start()
        .await
        .expect_err("node-local JWT keys cannot serve a sign-in across nodes");
}
