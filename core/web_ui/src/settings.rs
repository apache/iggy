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

//! Preferences for this browser: the colour theme and how often pages
//! reload their data.

use std::str::FromStr;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use dioxus::prelude::*;
use web_sys::StorageEvent;
use web_sys::wasm_bindgen::JsCast;
use web_sys::wasm_bindgen::closure::Closure;

use crate::storage;

const SETTINGS_KEY: &str = "iggy_ui_settings";

pub const MIN_REFRESH_INTERVAL_MS: u32 = 500;
pub const MAX_REFRESH_INTERVAL_MS: u32 = 3_600_000;
const DEFAULT_REFRESH_INTERVAL_MS: u32 = 4_000;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Theme {
    /// Follows the operating system's light or dark preference.
    #[default]
    System,
    Light,
    Dark,
}

impl Theme {
    pub const ALL: [Self; 3] = [Self::System, Self::Light, Self::Dark];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::System => "system",
            Self::Light => "light",
            Self::Dark => "dark",
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::System => "System",
            Self::Light => "Light",
            Self::Dark => "Dark",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct UiSettings {
    pub theme: Theme,
    #[serde(rename = "refresh_interval_ms")]
    pub refresh_interval: RefreshInterval,
}

impl UiSettings {
    /// Falls back to the defaults when nothing is stored or storage is
    /// blocked.
    pub fn restore() -> Self {
        storage::read::<Map<String, Value>>(SETTINGS_KEY)
            .map_or_else(Self::default, |stored| Self::from_stored(&stored))
    }

    pub fn persist(self) {
        // A failed write only means the defaults come back after a reload.
        storage::write(SETTINGS_KEY, &self);
    }

    /// Reads each field on its own, so a value this version cannot read, such
    /// as a theme added later, resets only that field.
    fn from_stored(stored: &Map<String, Value>) -> Self {
        Self {
            theme: stored_field(stored, "theme").unwrap_or_default(),
            refresh_interval: stored_field(stored, "refresh_interval_ms").unwrap_or_default(),
        }
    }
}

/// Keeps `settings` in step with other tabs of this site, which the browser
/// reports through `storage` events. Without this, a save in one tab would
/// write back the other tab's old theme or interval. The listener lives as
/// long as the page.
pub fn follow_other_tabs(mut settings: Signal<UiSettings>) {
    let Some(window) = web_sys::window() else {
        return;
    };
    let listener = Closure::<dyn FnMut(StorageEvent)>::new(move |event: StorageEvent| {
        // No key means another tab cleared the site's storage.
        if event.key().is_none_or(|key| key == SETTINGS_KEY) {
            settings.set(UiSettings::restore());
        }
    });
    // Without the listener, tabs only fall out of step, so a failure is
    // ignored.
    let _: Option<()> = window
        .add_event_listener_with_callback("storage", listener.as_ref().unchecked_ref())
        .ok();
    listener.forget();
}

fn stored_field<T: DeserializeOwned>(stored: &Map<String, Value>, name: &str) -> Option<T> {
    serde_json::from_value(stored.get(name)?.clone()).ok()
}

/// How often pages reload their data, in milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "u32", into = "u32")]
pub struct RefreshInterval(u32);

impl RefreshInterval {
    pub const fn ms(self) -> u32 {
        self.0
    }
}

impl Default for RefreshInterval {
    fn default() -> Self {
        Self(DEFAULT_REFRESH_INTERVAL_MS)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "Enter a whole number of milliseconds from {MIN_REFRESH_INTERVAL_MS} to {MAX_REFRESH_INTERVAL_MS}"
)]
pub struct InvalidRefreshInterval;

impl TryFrom<u32> for RefreshInterval {
    type Error = InvalidRefreshInterval;

    fn try_from(ms: u32) -> Result<Self, Self::Error> {
        if (MIN_REFRESH_INTERVAL_MS..=MAX_REFRESH_INTERVAL_MS).contains(&ms) {
            Ok(Self(ms))
        } else {
            Err(InvalidRefreshInterval)
        }
    }
}

impl From<RefreshInterval> for u32 {
    fn from(interval: RefreshInterval) -> Self {
        interval.0
    }
}

impl FromStr for RefreshInterval {
    type Err = InvalidRefreshInterval;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let ms = text
            .trim()
            .parse::<u32>()
            .map_err(|_| InvalidRefreshInterval)?;
        Self::try_from(ms)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stored(json: &str) -> UiSettings {
        UiSettings::from_stored(&serde_json::from_str(json).unwrap())
    }

    #[test]
    fn given_interval_in_range_should_accept_it() {
        assert_eq!(" 500 ".parse(), Ok(RefreshInterval(500)));
        assert_eq!("3600000".parse(), Ok(RefreshInterval(3_600_000)));
    }

    #[test]
    fn given_saved_settings_should_read_back_the_same() {
        let settings = UiSettings {
            theme: Theme::Dark,
            refresh_interval: RefreshInterval(1_500),
        };
        let json = serde_json::to_string(&settings).unwrap();
        assert_eq!(json, r#"{"theme":"dark","refresh_interval_ms":1500}"#);
        assert_eq!(stored(&json), settings);
    }

    #[test]
    fn given_one_unreadable_stored_field_should_reset_only_that_field() {
        let bad_interval = stored(r#"{"theme":"light","refresh_interval_ms":1}"#);
        assert_eq!(bad_interval.theme, Theme::Light);
        assert_eq!(bad_interval.refresh_interval, RefreshInterval::default());

        let unknown_theme = stored(r#"{"theme":"sepia","refresh_interval_ms":800,"later":true}"#);
        assert_eq!(unknown_theme.theme, Theme::System);
        assert_eq!(unknown_theme.refresh_interval, RefreshInterval(800));

        assert_eq!(stored("{}"), UiSettings::default());
    }

    #[test]
    fn given_interval_out_of_range_or_not_a_number_should_refuse_it() {
        for text in ["499", "3600001", "-1", "1.5", "soon", ""] {
            assert_eq!(
                text.parse::<RefreshInterval>(),
                Err(InvalidRefreshInterval),
                "{text}"
            );
        }
    }
}
