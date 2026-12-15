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

//! Settings the hosting environment supplies when the UI starts.
//!
//! The bundle ships a `config.json` with an empty `api_url`, so the UI that
//! `iggy-server` embeds calls its own origin. The standalone image serves a
//! copy written from `PUBLIC_IGGY_API_URL` when the container starts.

use gloo_net::http::Request;
use serde::Deserialize;

/// The API URL a development build was compiled against, used when
/// `config.json` gives none, so `dx serve` can reach a server on another
/// port without editing the committed file.
const BUILD_API_URL: Option<&str> = option_env!("IGGY_WEB_UI_API_URL");

#[derive(Debug, Default, Deserialize)]
pub struct RuntimeConfig {
    #[serde(default)]
    api_url: String,
}

/// Any failure other than a missing file. Falling back to the serving origin
/// then would send API calls to a host that may only serve the UI.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("{url} answered {status}")]
    Status { url: String, status: u16 },
    #[error("could not read {url}: {reason}")]
    Network { url: String, reason: String },
    #[error("{url} is not valid: {reason}")]
    Invalid { url: String, reason: String },
}

impl RuntimeConfig {
    /// A missing file falls back to the server's own origin, so a hand-built
    /// bundle still works when served by `iggy-server`.
    pub async fn load() -> Result<Self, ConfigError> {
        let url = config_url(dioxus::cli_config::base_path().as_deref());
        let response = Request::get(&url)
            .send()
            .await
            .map_err(|error| ConfigError::Network {
                url: url.clone(),
                reason: error.to_string(),
            })?;
        match response.status() {
            404 => Ok(Self::default()),
            _ if response.ok() => response.json().await.map_err(|error| ConfigError::Invalid {
                url,
                reason: error.to_string(),
            }),
            status => Err(ConfigError::Status { url, status }),
        }
    }

    /// Empty means the origin that served the UI.
    pub fn api_url(&self) -> &str {
        match (self.api_url.as_str(), BUILD_API_URL) {
            ("", Some(built)) => built,
            (configured, _) => configured,
        }
    }
}

/// `config.json` sits at the bundle root, which is not the current page's
/// directory once the router has navigated.
fn config_url(base_path: Option<&str>) -> String {
    match base_path.map(|base| base.trim_matches('/')) {
        Some(base) if !base.is_empty() => format!("/{base}/config.json"),
        _ => "/config.json".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_base_path_in_any_form_should_build_root_relative_url() {
        assert_eq!(config_url(Some("ui")), "/ui/config.json");
        assert_eq!(config_url(Some("/ui/")), "/ui/config.json");
        assert_eq!(config_url(Some("")), "/config.json");
        assert_eq!(config_url(None), "/config.json");
    }

    #[test]
    fn given_committed_config_should_leave_the_api_url_empty() {
        let committed: RuntimeConfig =
            serde_json::from_str(include_str!("../public/config.json")).unwrap();
        assert_eq!(committed.api_url, "");
    }

    #[test]
    fn given_config_without_api_url_should_default_to_same_origin() {
        let same_origin: RuntimeConfig = serde_json::from_str("{}").unwrap();
        assert_eq!(same_origin.api_url, "");
        let elsewhere: RuntimeConfig =
            serde_json::from_str(r#"{"api_url":"https://iggy.example.com:3000"}"#).unwrap();
        assert_eq!(elsewhere.api_url, "https://iggy.example.com:3000");
    }
}
