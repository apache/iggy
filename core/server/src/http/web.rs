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

use axum::Router;
use axum::body::Body;
use axum::extract::Path;
use axum::http::{HeaderMap, Response, StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::get;
use rust_embed::{Embed, EmbeddedFile};

/// Precompressed copies that the bundle ships next to its assets, as the
/// content coding and the file suffix, most preferred first.
const PRECOMPRESSED: [(&str, &str); 2] = [("br", ".br"), ("gzip", ".gz")];

#[derive(Embed)]
#[folder = "../web_ui/dist/public/"]
#[allow_missing = true]
struct WebAssets;

impl WebAssets {
    fn get_file(path: &str) -> Option<EmbeddedFile> {
        <Self as Embed>::get(path)
    }
}

pub fn router() -> Router {
    Router::new()
        .route("/ui/{*wildcard}", get(serve_web_asset))
        .route("/ui", get(serve_index))
        .route("/ui/", get(serve_index))
}

async fn serve_index() -> impl IntoResponse {
    serve_file("index.html", "")
}

async fn serve_web_asset(Path(wildcard): Path<String>, headers: HeaderMap) -> impl IntoResponse {
    let accept_encoding = headers
        .get(header::ACCEPT_ENCODING)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    if let Some(response) = try_serve_file(&wildcard, accept_encoding) {
        return response;
    }

    if !wildcard.contains('.') {
        return serve_file("index.html", "");
    }

    not_found()
}

#[expect(
    clippy::unwrap_used,
    reason = "the status and the other header values are constants, and `mime_guess` names a \
              type of its static table or `application/octet-stream`, all visible ASCII, so \
              every header value is valid"
)]
fn try_serve_file(path: &str, accept_encoding: &str) -> Option<Response<Body>> {
    let asset = WebAssets::get_file(path)?;
    let mime = mime_guess::from_path(path).first_or_octet_stream();
    let mut response = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, mime.as_ref())
        .header(header::CACHE_CONTROL, cache_control(path));

    let mut variants = PRECOMPRESSED
        .iter()
        .filter_map(|(coding, suffix)| {
            WebAssets::get_file(&format!("{path}{suffix}")).map(|file| (*coding, file))
        })
        .peekable();
    if variants.peek().is_some() {
        response = response.header(header::VARY, "accept-encoding");
    }
    let body = match variants.find(|(coding, _)| accepts(accept_encoding, coding)) {
        Some((coding, file)) => {
            response = response.header(header::CONTENT_ENCODING, coding);
            file.data
        }
        None => asset.data,
    };

    Some(response.body(Body::from(body)).unwrap())
}

/// Whether an `Accept-Encoding` value allows `coding`, which it refuses with
/// `q=0`.
fn accepts(accept_encoding: &str, coding: &str) -> bool {
    accept_encoding.split(',').any(|item| {
        let mut parts = item.split(';').map(str::trim);
        parts
            .next()
            .is_some_and(|name| name.eq_ignore_ascii_case(coding))
            && parts.all(|param| {
                param
                    .strip_prefix("q=")
                    .and_then(|weight| weight.parse::<f32>().ok())
                    .is_none_or(|weight| weight > 0.0)
            })
    })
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

fn serve_file(path: &str, accept_encoding: &str) -> Response<Body> {
    try_serve_file(path, accept_encoding).unwrap_or_else(not_found)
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
    fn given_accept_encoding_when_checking_a_coding_should_honor_names_and_zero_weights() {
        assert!(accepts("gzip, deflate, br, zstd", "br"));
        assert!(accepts("GZIP;q=0.5", "gzip"));
        assert!(!accepts("gzip, deflate", "br"));
        assert!(!accepts("br;q=0, gzip", "br"));
        assert!(!accepts("brotli", "br"));
        assert!(!accepts("", "gzip"));
    }
}
