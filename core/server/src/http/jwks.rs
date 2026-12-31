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

//! JWKS key resolver for trusted-issuer (A2A) JWT verification.
//!
//! Ported from `server::http::jwt::jwks`. Keys are fetched lazily per
//! `{issuer, kid}` and cached in a `DashMap`; a refresh re-reads the issuer's
//! key set and evicts cached kids no longer present (rotation cleanup).

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::Arc;
use std::time::{Duration, Instant};

use dashmap::DashMap;
use iggy_common::IggyError;
use jsonwebtoken::DecodingKey;
use serde::Deserialize;
use strum::EnumString;
use tokio::sync::Mutex;

use crate::external_auth::read_capped_body;

/// Minimum wall-clock gap between outbound JWKS fetches for one trusted issuer.
/// No fetch is issued inside this window. A miss is authoritative when the
/// last fetch succeeded: the issuer's key set was just read, so an absent `kid`
/// is genuinely absent. After a fetch that failed, a miss reports that failure.
/// This bounds a pre-auth caller replaying unknown `kid`s to at most one
/// outbound request per issuer per window; the trade is that a freshly rotated
/// key is only discoverable once the window elapses.
const JWKS_REFRESH_MIN_INTERVAL: Duration = Duration::from_secs(10);

/// Longest wait for one key, both for the fetch of another caller and for the
/// whole response, so an issuer that stalls cannot hold up every later miss.
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(10);

thread_local! {
    // cyper's `Client` is `!Send`/`!Sync` (`Rc`-backed) and its build returns a
    // `Result`, so it cannot be a global `OnceLock`. compio is thread-per-core;
    // keep one client per thread. The `Rc` inner makes cloning cheap, so callers
    // take an owned handle. The issuer's host is looked up off the shard thread.
    // The build loads the TLS backend, which can fail on the host, so the
    // failure is kept and every fetch on this thread reports it.
    static HTTP_CLIENT: Result<cyper::Client, String> = cyper::Client::builder()
        .custom_resolver(iggy_object_store::ShardResolver::default())
        .build()
        .map_err(|error| error.to_string());
}

/// Gives the HTTP client of the thread that fetches.
type HttpClientSource = fn() -> Result<cyper::Client, String>;

fn get_http_client() -> Result<cyper::Client, String> {
    HTTP_CLIENT.with(Clone::clone)
}

/// JWK key type enumeration
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
enum JwkKeyType {
    /// RSA key type
    Rsa,
    /// EC (Elliptic Curve) key type
    Ec,
    /// A key type this verifier cannot use, such as `OKP` for Ed25519. Kept
    /// as a variant so one such key does not fail the whole set.
    #[serde(other)]
    Unsupported,
}

/// EC curve type enumeration
#[derive(Debug, Clone, Copy, EnumString)]
#[strum(serialize_all = "UPPERCASE")]
enum EcCurve {
    /// P-256 curve
    #[strum(serialize = "P-256")]
    P256,
    /// P-384 curve
    #[strum(serialize = "P-384")]
    P384,
    /// P-521 curve
    #[strum(serialize = "P-521")]
    P521,
}

#[derive(Debug, Deserialize)]
struct Jwk {
    kty: JwkKeyType,
    kid: Option<String>,
    n: Option<String>,
    e: Option<String>,
    x: Option<String>,
    y: Option<String>,
    crv: Option<String>,
}

#[derive(Debug, Deserialize)]
struct JwkSet {
    keys: Vec<Jwk>,
}

#[derive(Debug, Clone, Hash, Eq, PartialEq)]
struct CacheKey {
    issuer: String,
    kid: String,
}

/// The last fetch of one issuer's key set.
#[derive(Debug, Clone, Copy)]
struct LastFetch {
    started_at: Instant,
    /// `false` while the fetch runs, and after one that failed or whose caller
    /// went away. Its miss says nothing about the key.
    succeeded: bool,
}

#[derive(Debug, Clone)]
pub struct JwksClient {
    http_client: HttpClientSource,
    cache: DashMap<CacheKey, DecodingKey>,
    /// Per-issuer single-flight and rate-limit guard. The async mutex serialises
    /// refresh attempts for one issuer so a burst of concurrent misses collapses
    /// onto a single fetch; the inner value is the last fetch of that issuer
    /// and gates [`JWKS_REFRESH_MIN_INTERVAL`]. Keyed only by issuer
    /// (operator-configured, bounded), never by the attacker-controlled `kid`.
    refresh_guards: DashMap<String, Arc<Mutex<Option<LastFetch>>>>,
}

impl Default for JwksClient {
    fn default() -> Self {
        Self::new(get_http_client)
    }
}

impl JwksClient {
    /// A client that fetches through `http_client`. The default one follows
    /// redirects.
    pub fn new(http_client: HttpClientSource) -> Self {
        Self {
            http_client,
            cache: DashMap::new(),
            refresh_guards: DashMap::new(),
        }
    }

    /// Resolve the decoding key for `{issuer, kid}`, fetching and caching the
    /// issuer's JWKS on a cache miss. Returns the rich [`IggyError`] built during
    /// the fetch so the caller can log why a trusted-issuer token could not be
    /// verified instead of collapsing every failure into an opaque miss.
    ///
    /// A cache miss is served under a per-issuer guard: concurrent misses fetch
    /// once, and within [`JWKS_REFRESH_MIN_INTERVAL`] of the last fetch a miss is
    /// treated as a known-absent `kid` and rejected without an outbound request,
    /// or as [`IggyError::CannotFetchJwks`] when that fetch did not succeed.
    /// This keeps an unauthenticated caller replaying unknown `kid`s from
    /// amplifying into unbounded fetches against the issuer's JWKS endpoint.
    ///
    /// Waits at most [`LOOKUP_TIMEOUT`], then returns
    /// [`IggyError::CannotFetchJwks`].
    pub async fn get_key(
        &self,
        issuer: &str,
        jwks_url: &str,
        kid: &str,
    ) -> Result<DecodingKey, IggyError> {
        self.get_key_within(LOOKUP_TIMEOUT, issuer, jwks_url, kid)
            .await
    }

    async fn get_key_within(
        &self,
        limit: Duration,
        issuer: &str,
        jwks_url: &str,
        kid: &str,
    ) -> Result<DecodingKey, IggyError> {
        let cache_key = CacheKey {
            issuer: issuer.to_string(),
            kid: kid.to_string(),
        };

        // Positive-cache fast path: no lock, no fetch.
        if let Some(key) = self.cache.get(&cache_key) {
            return Ok(key.clone());
        }
        self.fetch_key_within(limit, &cache_key, jwks_url).await
    }

    /// The key for `{issuer, kid}` when the one from [`Self::get_key`] does not
    /// fit a signature, because an issuer can replace a key and keep its `kid`.
    /// Skips the cache, but keeps to the same limits: within
    /// [`JWKS_REFRESH_MIN_INTERVAL`] of the last fetch it returns the key of
    /// that fetch, which can be the same one.
    pub async fn reread_key(
        &self,
        issuer: &str,
        jwks_url: &str,
        kid: &str,
    ) -> Result<DecodingKey, IggyError> {
        let cache_key = CacheKey {
            issuer: issuer.to_string(),
            kid: kid.to_string(),
        };
        self.fetch_key_within(LOOKUP_TIMEOUT, &cache_key, jwks_url)
            .await
    }

    async fn fetch_key_within(
        &self,
        limit: Duration,
        cache_key: &CacheKey,
        jwks_url: &str,
    ) -> Result<DecodingKey, IggyError> {
        compio::time::timeout(limit, self.fetch_key(cache_key, jwks_url))
            .await
            .unwrap_or_else(|_| Err(IggyError::CannotFetchJwks("timed out".to_owned())))
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "the per-issuer guard is held across the JWKS fetch on purpose: that hold \
                  serialises concurrent misses onto one outbound request, and releasing it \
                  before the await would defeat the single flight"
    )]
    async fn fetch_key(
        &self,
        cache_key: &CacheKey,
        jwks_url: &str,
    ) -> Result<DecodingKey, IggyError> {
        let issuer = &cache_key.issuer;
        // Take the per-issuer guard so concurrent misses serialise onto one
        // fetch. Clone the Arc out and drop the DashMap entry lock before the
        // await, so no shard lock is held across the network I/O.
        let guard_entry = self.refresh_guards.entry(issuer.clone()).or_default();
        let guard = guard_entry.value().clone();
        drop(guard_entry);
        let mut last_fetch = guard.lock().await;

        // Inside the refresh window the key set of a fetch that succeeded still
        // stands, also when a prior holder of the guard made it while we waited.
        // A miss here means the kid is genuinely absent: reject without touching
        // the network. One per-issuer timestamp both negative-caches unknown
        // kids and rate-limits outbound fetches, with no attacker-keyed state.
        if let Some(fetch) = *last_fetch
            && fetch.started_at.elapsed() < JWKS_REFRESH_MIN_INTERVAL
        {
            return if fetch.succeeded {
                self.cached_key(cache_key)
            } else {
                Err(IggyError::CannotFetchJwks(
                    "the last fetch did not succeed".to_owned(),
                ))
            };
        }

        // Stale or first contact: fetch. Record the attempt up front so a failing
        // issuer is rate-limited too, not re-hit on every miss.
        let fetch = last_fetch.insert(LastFetch {
            started_at: Instant::now(),
            succeeded: false,
        });
        self.refresh_keys(issuer, jwks_url).await?;
        fetch.succeeded = true;
        self.cached_key(cache_key)
    }

    fn cached_key(&self, cache_key: &CacheKey) -> Result<DecodingKey, IggyError> {
        self.cache
            .get(cache_key)
            .map(|entry| entry.clone())
            .ok_or(IggyError::InvalidAccessToken)
    }

    /// Let the next miss of every issuer fetch again.
    #[cfg(test)]
    pub fn end_refresh_window(&self) {
        self.refresh_guards.clear();
    }

    async fn refresh_keys(&self, issuer: &str, jwks_url: &str) -> Result<(), IggyError> {
        // The cyper client is `!Send`; callers reached from the axum extractor
        // wrap this future in `SendWrapper` (see `http::extractor`), so it is
        // free to await cyper directly here.
        let client = (self.http_client)().map_err(|reason| {
            IggyError::CannotFetchJwks(format!(
                "failed to build cyper HTTP client for JWKS: {reason}"
            ))
        })?;
        let request = client
            .get(jwks_url)
            .map_err(|e| IggyError::CannotFetchJwks(format!("Failed to build request: {e}")))?
            .build();
        let response = client
            .execute(request)
            .await
            .map_err(|e| IggyError::CannotFetchJwks(format!("HTTP request failed: {e}")))?;

        let status = response.status();
        if !status.is_success() {
            return Err(IggyError::CannotFetchJwks(format!(
                "the key endpoint answered HTTP {}",
                status.as_u16()
            )));
        }

        let body = read_capped_body(response).await.map_err(|e| {
            IggyError::CannotFetchJwks(format!("Failed to read response body: {e}"))
        })?;

        let jwks: JwkSet = serde_json::from_slice(&body)
            .map_err(|e| IggyError::CannotFetchJwks(format!("Failed to parse JWKS: {e}")))?;

        self.replace_keys(issuer, jwks)
    }

    /// Make `jwks` the only cached keys of `issuer`, which drops revoked and
    /// rotated ones. Every key is decoded first, so a set with a broken key
    /// changes nothing.
    fn replace_keys(&self, issuer: &str, jwks: JwkSet) -> Result<(), IggyError> {
        let mut decoded: HashMap<String, DecodingKey> = HashMap::new();
        for mut key in jwks.keys {
            if let Some(kid) = key.kid.take()
                && let Some(decoding_key) = key.decoding_key()?
            {
                let _: Option<DecodingKey> = decoded.insert(kid, decoding_key);
            }
        }

        self.cache
            .retain(|cached, _| cached.issuer != issuer || decoded.contains_key(&cached.kid));
        for (kid, decoding_key) in decoded {
            let cache_key = CacheKey {
                issuer: issuer.to_string(),
                kid,
            };
            let _: Option<DecodingKey> = self.cache.insert(cache_key, decoding_key);
        }
        Ok(())
    }
}

impl Jwk {
    /// `None` for a key of a type or curve that this verifier cannot use. One
    /// that it could use but that lacks a member is an error, so the caller does
    /// not take it for a key that the issuer removed.
    fn decoding_key(&self) -> Result<Option<DecodingKey>, IggyError> {
        match self.kty {
            JwkKeyType::Rsa => {
                let (Some(n), Some(e)) = (&self.n, &self.e) else {
                    return Err(IggyError::CannotFetchJwks(
                        "an RSA key lacks 'n' or 'e'".to_owned(),
                    ));
                };
                DecodingKey::from_rsa_components(n, e)
                    .map(Some)
                    .map_err(|e| IggyError::CannotFetchJwks(format!("Invalid RSA key: {e}")))
            }
            JwkKeyType::Ec => {
                let curve = self.crv.as_deref().map(str::parse::<EcCurve>);
                if matches!(curve, Some(Err(_))) {
                    return Ok(None);
                }
                let (Some(x), Some(y), Some(_)) = (&self.x, &self.y, curve) else {
                    return Err(IggyError::CannotFetchJwks(
                        "an EC key lacks 'crv', 'x' or 'y'".to_owned(),
                    ));
                };
                DecodingKey::from_ec_components(x, y)
                    .map(Some)
                    .map_err(|e| IggyError::CannotFetchJwks(format!("Invalid EC key: {e}")))
            }
            JwkKeyType::Unsupported => Ok(None),
        }
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use super::*;
    use jsonwebtoken::DecodingKey;
    use message_bus::transports::tls::install_default_crypto_provider;

    const TEST_ISSUER: &str = "https://test-issuer.com";
    const TEST_KID: &str = "test-key";

    fn create_test_decoding_key() -> DecodingKey {
        // Use HMAC secret to create a simple test DecodingKey
        // Note: This is only for testing cache logic, not a real RSA/EC key
        DecodingKey::from_secret(b"test-secret-key-for-cache-testing-only")
            .expect("create a key from the non-empty test secret")
    }

    #[test]
    fn test_cache_key_equality() {
        let key1 = CacheKey {
            issuer: TEST_ISSUER.to_string(),
            kid: TEST_KID.to_string(),
        };
        let key2 = CacheKey {
            issuer: TEST_ISSUER.to_string(),
            kid: TEST_KID.to_string(),
        };
        assert_eq!(key1, key2);
    }

    #[test]
    fn test_cache_key_different_issuer() {
        let key1 = CacheKey {
            issuer: "issuer1".to_string(),
            kid: TEST_KID.to_string(),
        };
        let key2 = CacheKey {
            issuer: "issuer2".to_string(),
            kid: TEST_KID.to_string(),
        };
        assert_ne!(key1, key2);
    }

    #[test]
    fn test_cache_key_different_kid() {
        let key1 = CacheKey {
            issuer: TEST_ISSUER.to_string(),
            kid: "kid1".to_string(),
        };
        let key2 = CacheKey {
            issuer: TEST_ISSUER.to_string(),
            kid: "kid2".to_string(),
        };
        assert_ne!(key1, key2);
    }

    #[test]
    fn given_key_of_unknown_type_when_parsing_key_set_should_keep_the_others() {
        let set: JwkSet = serde_json::from_str(
            r#"{"keys": [
                {"kty": "OKP", "kid": "ed", "crv": "Ed25519", "x": "AA"},
                {"kty": "RSA", "kid": "rsa", "n": "AQAB", "e": "AQAB"}
            ]}"#,
        )
        .expect("one unknown key type must not fail the set");
        assert!(matches!(set.keys[0].kty, JwkKeyType::Unsupported));
        assert!(matches!(set.keys[1].kty, JwkKeyType::Rsa));
    }

    #[compio::test]
    async fn given_failed_fetch_when_asked_again_in_the_window_should_not_call_the_key_absent() {
        install_default_crypto_provider();
        // Bound and dropped, so nothing listens there.
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .and_then(|listener| listener.local_addr())
            .expect("a free port")
            .port();
        let url = format!("http://127.0.0.1:{port}/jwks");
        let client = JwksClient::default();
        for attempt in ["fetch", "window"] {
            assert!(
                matches!(
                    client.get_key(TEST_ISSUER, &url, TEST_KID).await,
                    Err(IggyError::CannotFetchJwks(_))
                ),
                "{attempt}"
            );
        }
    }

    #[compio::test]
    async fn given_stalled_key_endpoint_when_two_lookups_miss_should_end_both_in_one_limit() {
        const LIMIT: Duration = Duration::from_secs(1);
        install_default_crypto_provider();
        // Takes connections and never answers.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a free port");
        let address = listener.local_addr().expect("a bound listener");
        let url = format!("http://{address}/jwks");
        let client = JwksClient::default();
        let started = Instant::now();
        let lookups = futures::future::join_all(
            ["first", "second"].map(|kid| client.get_key_within(LIMIT, TEST_ISSUER, &url, kid)),
        )
        .await;
        for lookup in lookups {
            assert!(matches!(lookup, Err(IggyError::CannotFetchJwks(_))));
        }
        let waited = started.elapsed();
        assert!(waited < LIMIT.mul_f32(1.8), "{waited:?}");
    }

    #[test]
    fn given_key_set_when_replacing_should_change_all_keys_of_the_issuer_or_none() {
        fn key_set(second_modulus: &str) -> JwkSet {
            serde_json::from_value(serde_json::json!({"keys": [
                {"kty": "RSA", "kid": "new", "n": "AQAB", "e": "AQAB"},
                {"kty": "RSA", "kid": "second", "n": second_modulus, "e": "AQAB"},
            ]}))
            .expect("a key set")
        }
        let client = JwksClient::default();
        for issuer in [TEST_ISSUER, "other"] {
            client.cache.insert(
                CacheKey {
                    issuer: issuer.to_string(),
                    kid: "old".to_string(),
                },
                create_test_decoding_key(),
            );
        }
        let cached = || {
            let mut keys: Vec<(String, String)> = client
                .cache
                .iter()
                .map(|entry| (entry.key().issuer.clone(), entry.key().kid.clone()))
                .collect();
            keys.sort();
            keys
        };
        let before = cached();

        client
            .replace_keys(TEST_ISSUER, key_set("not base64!"))
            .expect_err("the second key is broken");
        assert_eq!(cached(), before);

        client
            .replace_keys(TEST_ISSUER, key_set("AQAB"))
            .expect("every key is usable");
        assert_eq!(
            cached(),
            [
                (TEST_ISSUER, "new"),
                (TEST_ISSUER, "second"),
                ("other", "old")
            ]
            .map(|(issuer, kid)| (issuer.to_string(), kid.to_string()))
        );
    }

    #[test]
    fn given_incomplete_key_when_replacing_should_refuse_the_set_unless_it_is_unsupported() {
        let client = JwksClient::default();
        let cache_key = CacheKey {
            issuer: TEST_ISSUER.to_string(),
            kid: TEST_KID.to_string(),
        };
        client
            .cache
            .insert(cache_key.clone(), create_test_decoding_key());
        let replace_with = |key: serde_json::Value| {
            let set = serde_json::from_value(serde_json::json!({"keys": [key]}));
            client.replace_keys(TEST_ISSUER, set.expect("a key set"))
        };
        for incomplete in [
            serde_json::json!({"kty": "RSA", "kid": TEST_KID, "e": "AQAB"}),
            serde_json::json!({"kty": "RSA", "kid": TEST_KID, "n": "AQAB"}),
            serde_json::json!({"kty": "EC", "kid": TEST_KID, "x": "AQAB", "y": "AQAB"}),
            serde_json::json!({"kty": "EC", "kid": TEST_KID, "crv": "P-256", "y": "AQAB"}),
            serde_json::json!({"kty": "EC", "kid": TEST_KID, "crv": "P-256", "x": "AQAB"}),
        ] {
            assert!(
                matches!(
                    replace_with(incomplete.clone()),
                    Err(IggyError::CannotFetchJwks(_))
                ),
                "{incomplete}"
            );
            assert!(client.cache.contains_key(&cache_key), "{incomplete}");
        }
        for unsupported in [
            serde_json::json!({"kty": "OKP", "kid": "other"}),
            serde_json::json!({"kty": "EC", "kid": "other", "crv": "secp256k1"}),
        ] {
            replace_with(unsupported).expect("a key to skip");
        }
        assert!(client.cache.is_empty(), "the set no longer holds the key");
    }

    #[test]
    fn test_jwks_client_default() {
        let client = JwksClient::default();
        assert!(client.cache.is_empty());
    }

    #[test]
    fn test_cache_insert_and_get() {
        let client = JwksClient::default();
        let cache_key = CacheKey {
            issuer: TEST_ISSUER.to_string(),
            kid: TEST_KID.to_string(),
        };
        let decoding_key = create_test_decoding_key();

        client.cache.insert(cache_key.clone(), decoding_key);

        assert!(client.cache.get(&cache_key).is_some());
    }

    #[test]
    fn test_cache_multiple_keys() {
        let client = JwksClient::default();

        let key1 = CacheKey {
            issuer: "issuer1".to_string(),
            kid: "kid1".to_string(),
        };
        let key2 = CacheKey {
            issuer: "issuer2".to_string(),
            kid: "kid2".to_string(),
        };

        let decoding_key1 = create_test_decoding_key();
        let decoding_key2 = create_test_decoding_key();

        client.cache.insert(key1.clone(), decoding_key1);
        client.cache.insert(key2.clone(), decoding_key2);

        assert_eq!(client.cache.len(), 2);
        assert!(client.cache.get(&key1).is_some());
        assert!(client.cache.get(&key2).is_some());
    }
}
