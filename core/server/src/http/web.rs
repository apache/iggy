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

use std::borrow::Cow;

use axum::Router;
use axum::body::Body;
use axum::extract::Path;
use axum::http::{HeaderMap, Response, StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::get;
use bytes::Bytes;
use rust_embed::Embed;
use serde_json::json;

use crate::http::oidc::login::OidcLogin;

/// Precompressed copies that the bundle ships next to its assets, as the
/// content coding and the file suffix, most preferred first.
const PRECOMPRESSED: [(&str, &str); 2] = [("br", ".br"), ("gzip", ".gz")];
const IDENTITY: &str = "identity";
/// A qvalue of 1, in the thousandths that qvalues allow.
const FULL_WEIGHT: u16 = 1000;
/// Identity stays acceptable when a request does not name it, but any coding
/// the request names with a weight above zero comes first.
const UNNAMED_IDENTITY_WEIGHT: u16 = 1;

#[derive(Embed)]
#[folder = "../web_ui/dist/public/"]
#[allow_missing = true]
struct WebAssets;

impl WebAssets {
    fn data(path: &str) -> Option<Cow<'static, [u8]>> {
        <Self as Embed>::get(path).map(|file| file.data)
    }
}

/// `metrics_endpoint` is the scrape path the server resolved at start-up,
/// `None` when metrics are off. `oidc` is `None` when single sign-on is off.
pub fn router(metrics_endpoint: Option<&str>, oidc: Option<&OidcLogin>) -> Router {
    let config = runtime_config(metrics_endpoint, oidc);
    Router::new()
        // Shadows the `config.json` of the bundle, which cannot know them.
        .route(
            "/ui/config.json",
            get(move || async move { serve_config(config) }),
        )
        .route("/ui/{*wildcard}", get(serve_web_asset))
        .route("/ui", get(serve_index))
        .route("/ui/", get(serve_index))
}

/// The settings the UI reads before its first API call. An empty `api_url`
/// means the origin that served the UI.
fn runtime_config(metrics_endpoint: Option<&str>, oidc: Option<&OidcLogin>) -> Bytes {
    let config = json!({
        "api_url": "",
        "metrics_enabled": metrics_endpoint.is_some(),
        "metrics_path": metrics_endpoint.unwrap_or_default(),
        "oidc": {
            "enabled": oidc.is_some(),
            "display_name": oidc.map_or_default(|oidc| oidc.display_name.as_str()),
            "login_url": oidc.map_or_default(|oidc| oidc.login_url.as_str()),
        },
    });
    Bytes::from(config.to_string())
}

fn serve_config(config: Bytes) -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, "application/json"),
            (header::CACHE_CONTROL, cache_control("config.json")),
        ],
        config,
    )
}

async fn serve_index(headers: HeaderMap) -> impl IntoResponse {
    serve_file("index.html", &AcceptEncoding::from_headers(&headers))
}

async fn serve_web_asset(Path(wildcard): Path<String>, headers: HeaderMap) -> impl IntoResponse {
    let accept = AcceptEncoding::from_headers(&headers);
    if let Some(response) = try_serve_file(&wildcard, &accept) {
        return response;
    }

    if !wildcard.contains('.') {
        return serve_file("index.html", &accept);
    }

    not_found()
}

fn try_serve_file(path: &str, accept: &AcceptEncoding) -> Option<Response<Body>> {
    let identity = WebAssets::data(path)?;
    let variants = PRECOMPRESSED
        .iter()
        .filter_map(|(coding, suffix)| {
            WebAssets::data(&format!("{path}{suffix}")).map(|data| (*coding, data))
        })
        .collect();
    Some(respond(path, identity, variants, accept))
}

#[expect(
    clippy::unwrap_used,
    reason = "the status and the other header values are constants, and `mime_guess` names a \
              type of its static table or `application/octet-stream`, all visible ASCII, so \
              every header value is valid"
)]
fn respond(
    path: &str,
    identity: Cow<'static, [u8]>,
    variants: Vec<(&'static str, Cow<'static, [u8]>)>,
    accept: &AcceptEncoding,
) -> Response<Body> {
    let mut response = Response::builder();
    if !variants.is_empty() {
        response = response.header(header::VARY, "accept-encoding");
    }
    let codings = variants.iter().map(|(coding, _)| *coding);
    let Some(chosen) = accept.choose(codings.chain([IDENTITY])) else {
        return response
            .status(StatusCode::NOT_ACCEPTABLE)
            .body(Body::empty())
            .unwrap();
    };

    response = response
        .status(StatusCode::OK)
        .header(
            header::CONTENT_TYPE,
            mime_guess::from_path(path).first_or_octet_stream().as_ref(),
        )
        .header(header::CACHE_CONTROL, cache_control(path));
    let body = match variants.into_iter().find(|(coding, _)| *coding == chosen) {
        Some((coding, data)) => {
            response = response.header(header::CONTENT_ENCODING, coding);
            data
        }
        None => identity,
    };
    response.body(Body::from(body)).unwrap()
}

/// The `Accept-Encoding` fields of a request. A request without one gets
/// the identity coding, which every client can read.
struct AcceptEncoding<'a> {
    fields: Vec<&'a str>,
}

impl<'a> AcceptEncoding<'a> {
    fn from_headers(headers: &'a HeaderMap) -> Self {
        Self {
            fields: headers
                .get_all(header::ACCEPT_ENCODING)
                .iter()
                .filter_map(|value| value.to_str().ok())
                .collect(),
        }
    }

    /// The acceptable coding with the highest weight, or `None` when the
    /// request refuses all of them. A tie goes to the earlier candidate, so
    /// the order of the candidates is the server's preference.
    fn choose<'c>(&self, candidates: impl IntoIterator<Item = &'c str>) -> Option<&'c str> {
        let mut chosen = None;
        let mut chosen_weight = 0;
        for coding in candidates {
            let weight = self.weight(coding);
            if weight > chosen_weight {
                chosen = Some(coding);
                chosen_weight = weight;
            }
        }
        chosen
    }

    /// An entry that names the coding wins over `*`. Without either, only
    /// identity is acceptable, at the lowest weight.
    fn weight(&self, coding: &str) -> u16 {
        let mut wildcard = None;
        for (name, weight) in self.entries() {
            if name.eq_ignore_ascii_case(coding) {
                return weight;
            }
            if name == "*" && wildcard.is_none() {
                wildcard = Some(weight);
            }
        }
        match wildcard {
            Some(weight) => weight,
            None if coding == IDENTITY => UNNAMED_IDENTITY_WEIGHT,
            None => 0,
        }
    }

    /// Each coding with its weight. A malformed entry is skipped, so it
    /// cannot accept a coding the client did not ask for.
    fn entries(&self) -> impl Iterator<Item = (&'a str, u16)> + '_ {
        self.fields
            .iter()
            .flat_map(|field| field.split(','))
            .filter_map(|entry| {
                let mut parts = entry.split(';').map(str::trim);
                let name = parts.next().filter(|name| !name.is_empty())?;
                let mut weight = FULL_WEIGHT;
                for parameter in parts {
                    let (key, value) = parameter.split_once('=')?;
                    if key.trim_end().eq_ignore_ascii_case("q") {
                        weight = parse_qvalue(value.trim_start())?;
                    }
                }
                Some((name, weight))
            })
    }
}

/// A qvalue (`0` to `1` with up to three decimals) in thousandths.
fn parse_qvalue(text: &str) -> Option<u16> {
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    if fraction.len() > 3 || !fraction.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let thousandths = fraction
        .bytes()
        .chain(std::iter::repeat(b'0'))
        .take(3)
        .fold(0, |value, digit| value * 10 + u16::from(digit - b'0'));
    match (whole, thousandths) {
        ("0", _) => Some(thousandths),
        ("1", 0) => Some(FULL_WEIGHT),
        _ => None,
    }
}

/// File names under `assets/` carry a content hash, so a cached copy never
/// goes stale. `index.html` and `config.json` are checked on every load.
fn cache_control(path: &str) -> &'static str {
    if path.starts_with("assets/") {
        "public, max-age=31536000, immutable"
    } else {
        "no-cache"
    }
}

fn serve_file(path: &str, accept: &AcceptEncoding) -> Response<Body> {
    try_serve_file(path, accept).unwrap_or_else(not_found)
}

fn not_found() -> Response<Body> {
    let mut response = Response::new(Body::from("Not Found"));
    *response.status_mut() = StatusCode::NOT_FOUND;
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_hashed_asset_path_when_choosing_cache_control_should_be_immutable() {
        assert_eq!(
            cache_control("assets/iggy-web-ui_bg-dxh8db675f38535abb6.wasm"),
            "public, max-age=31536000, immutable"
        );
    }

    #[test]
    fn given_app_shell_or_config_when_choosing_cache_control_should_revalidate() {
        assert_eq!(cache_control("index.html"), "no-cache");
        assert_eq!(cache_control("config.json"), "no-cache");
    }

    #[test]
    fn given_metrics_setting_when_building_the_config_should_name_the_endpoint() {
        let parse = |config: Bytes| serde_json::from_slice::<serde_json::Value>(&config).unwrap();
        assert_eq!(
            parse(runtime_config(Some("/custom"), None)),
            json!({
                "api_url": "",
                "metrics_enabled": true,
                "metrics_path": "/custom",
                "oidc": {"enabled": false, "display_name": "", "login_url": ""},
            })
        );
        assert_eq!(
            parse(runtime_config(None, None)),
            json!({
                "api_url": "",
                "metrics_enabled": false,
                "metrics_path": "",
                "oidc": {"enabled": false, "display_name": "", "login_url": ""},
            })
        );
    }

    #[test]
    fn given_oidc_when_building_the_config_should_name_the_provider_and_login_url() {
        let oidc = crate::http::oidc::login::tests::oidc_login();
        let config: serde_json::Value =
            serde_json::from_slice(&runtime_config(None, Some(&oidc))).unwrap();
        assert_eq!(
            config["oidc"],
            json!({
                "enabled": true,
                "display_name": "Example",
                "login_url": "https://iggy.example.com/auth/login",
            })
        );
    }

    const WASM: &str = "assets/iggy-web-ui_bg.wasm";

    fn accept(fields: &[&'static str]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for field in fields {
            let _: bool = headers.append(header::ACCEPT_ENCODING, field.parse().unwrap());
        }
        headers
    }

    fn wasm_response(fields: &[&'static str]) -> Response<Body> {
        let headers = accept(fields);
        respond(
            WASM,
            Cow::Borrowed(b"plain"),
            vec![
                ("br", Cow::Borrowed(b"brotli")),
                ("gzip", Cow::Borrowed(b"gzip")),
            ],
            &AcceptEncoding::from_headers(&headers),
        )
    }

    fn encoding(response: &Response<Body>) -> Option<&str> {
        response
            .headers()
            .get(header::CONTENT_ENCODING)
            .map(|value| value.to_str().unwrap())
    }

    fn choose(fields: &[&'static str]) -> Option<&'static str> {
        let headers = accept(fields);
        AcceptEncoding::from_headers(&headers).choose(["br", "gzip", IDENTITY])
    }

    #[test]
    fn given_brotli_refused_with_an_uppercase_q_when_serving_should_send_gzip() {
        let response = wasm_response(&["br;Q=0, gzip"]);
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(encoding(&response), Some("gzip"));
        assert_eq!(response.headers()[header::VARY], "accept-encoding");
    }

    #[test]
    fn given_gzip_weighted_above_brotli_when_serving_should_send_gzip() {
        let response = wasm_response(&["br;q=0.1, gzip;q=1"]);
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(encoding(&response), Some("gzip"));
    }

    #[test]
    fn given_no_accept_encoding_when_serving_should_send_identity_and_vary() {
        let response = wasm_response(&[]);
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(encoding(&response), None);
        assert_eq!(response.headers()[header::VARY], "accept-encoding");
        assert_eq!(
            response.headers()[header::CACHE_CONTROL],
            "public, max-age=31536000, immutable"
        );
    }

    #[test]
    fn given_every_coding_refused_when_serving_should_answer_not_acceptable() {
        let response = wasm_response(&["*;q=0"]);
        assert_eq!(response.status(), StatusCode::NOT_ACCEPTABLE);
        assert_eq!(response.headers()[header::VARY], "accept-encoding");
    }

    #[test]
    fn given_accept_encoding_when_choosing_should_take_the_highest_acceptable_weight() {
        assert_eq!(choose(&["gzip, deflate, br, zstd"]), Some("br"));
        assert_eq!(choose(&["br;Q=0, gzip"]), Some("gzip"));
        assert_eq!(choose(&["br;q=0.1, gzip;q=1"]), Some("gzip"));
        assert_eq!(choose(&["BR;q=0.5, gzip;q=0.5"]), Some("br"));
        assert_eq!(choose(&["gzip;q=0.5"]), Some("gzip"));
        assert_eq!(choose(&["gzip;q=0.5, identity"]), Some(IDENTITY));
        assert_eq!(choose(&["gzip;q=0.5, identity;q=0.2"]), Some("gzip"));
        assert_eq!(choose(&["brotli"]), Some(IDENTITY));
        assert_eq!(choose(&[]), Some(IDENTITY));
        assert_eq!(choose(&[""]), Some(IDENTITY));
    }

    #[test]
    fn given_several_accept_encoding_fields_when_choosing_should_read_them_all() {
        assert_eq!(choose(&["br;q=0", "gzip"]), Some("gzip"));
        assert_eq!(choose(&["identity;q=0", "gzip;q=0.3"]), Some("gzip"));
    }

    #[test]
    fn given_wildcard_or_identity_exclusion_when_choosing_should_honor_it() {
        assert_eq!(choose(&["*"]), Some("br"));
        assert_eq!(choose(&["br;q=0, *"]), Some("gzip"));
        assert_eq!(choose(&["*;q=0, identity"]), Some(IDENTITY));
        assert_eq!(choose(&["*;q=0"]), None);
        assert_eq!(choose(&["identity;q=0"]), None);
        assert_eq!(choose(&["identity;q=0, gzip"]), Some("gzip"));
    }

    #[test]
    fn given_malformed_weight_when_choosing_should_skip_that_entry() {
        assert_eq!(choose(&["br;q=2, gzip"]), Some("gzip"));
        assert_eq!(choose(&["br;q=0.0001, gzip;q=0.5"]), Some("gzip"));
        assert_eq!(choose(&["br;q=high, gzip;q=0.5"]), Some("gzip"));
        assert_eq!(choose(&["br;q, gzip;q=0.5"]), Some("gzip"));
    }

    #[test]
    fn given_qvalue_text_when_parsing_should_read_thousandths() {
        assert_eq!(parse_qvalue("1"), Some(1000));
        assert_eq!(parse_qvalue("1.000"), Some(1000));
        assert_eq!(parse_qvalue("0.5"), Some(500));
        assert_eq!(parse_qvalue("0.05"), Some(50));
        assert_eq!(parse_qvalue("0.123"), Some(123));
        assert_eq!(parse_qvalue("0"), Some(0));
        assert_eq!(parse_qvalue("1.5"), None);
        assert_eq!(parse_qvalue("0.1234"), None);
        assert_eq!(parse_qvalue("2"), None);
        assert_eq!(parse_qvalue(""), None);
        assert_eq!(parse_qvalue("-0"), None);
    }
}
