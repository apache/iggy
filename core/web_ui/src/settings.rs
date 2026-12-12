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

use serde::{Deserialize, Serialize};

use dioxus::prelude::*;
use web_sys::StorageEvent;
use web_sys::wasm_bindgen::JsCast;
use web_sys::wasm_bindgen::closure::Closure;

use crate::storage;

// One key per preference, so a tab that saves one of them never writes back
// another tab's old value of the other.
const THEME_KEY: &str = "iggy_ui_theme";
const REFRESH_INTERVAL_KEY: &str = "iggy_ui_refresh_interval_ms";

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

    pub fn persist(self) {
        // A failed write only means the default comes back after a reload.
        storage::write(THEME_KEY, &self);
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UiSettings {
    pub theme: Theme,
    pub refresh_interval: RefreshInterval,
}

impl UiSettings {
    /// A preference that is not stored, that this version cannot read, such
    /// as a theme added later, or that blocked storage hides falls back to its
    /// default.
    pub fn restore() -> Self {
        Self {
            theme: storage::read(THEME_KEY).unwrap_or_default(),
            refresh_interval: storage::read(REFRESH_INTERVAL_KEY).unwrap_or_default(),
        }
    }
}

/// Keeps `settings` in step with other tabs of this site, which the browser
/// reports through `storage` events. The listener lives as long as the page.
pub fn follow_other_tabs(mut settings: Signal<UiSettings>) {
    let Some(window) = web_sys::window() else {
        return;
    };
    let listener = Closure::<dyn FnMut(StorageEvent)>::new(move |event: StorageEvent| {
        // No key means another tab cleared the site's storage.
        if event
            .key()
            .is_none_or(|key| key == THEME_KEY || key == REFRESH_INTERVAL_KEY)
        {
            let restored = UiSettings::restore();
            if *settings.peek() != restored {
                settings.set(restored);
            }
        }
    });
    // Without the listener, tabs only fall out of step, so a failure is
    // ignored.
    let _: Option<()> = window
        .add_event_listener_with_callback("storage", listener.as_ref().unchecked_ref())
        .ok();
    listener.forget();
}

/// How often pages reload their data, in milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "u32", into = "u32")]
pub struct RefreshInterval(u32);

impl RefreshInterval {
    pub const fn ms(self) -> u32 {
        self.0
    }

    pub fn persist(self) {
        // A failed write only means the default comes back after a reload.
        storage::write(REFRESH_INTERVAL_KEY, &self);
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

    #[test]
    fn given_interval_in_range_should_accept_it() {
        assert_eq!(" 500 ".parse(), Ok(RefreshInterval(500)));
        assert_eq!("3600000".parse(), Ok(RefreshInterval(3_600_000)));
    }

    #[test]
    fn given_saved_preferences_should_read_back_the_same() {
        let theme = serde_json::to_string(&Theme::Dark).unwrap();
        assert_eq!(theme, r#""dark""#);
        assert_eq!(serde_json::from_str::<Theme>(&theme).unwrap(), Theme::Dark);

        let interval = serde_json::to_string(&RefreshInterval(1_500)).unwrap();
        assert_eq!(interval, "1500");
        assert_eq!(
            serde_json::from_str::<RefreshInterval>(&interval).unwrap(),
            RefreshInterval(1_500)
        );
    }

    #[test]
    fn given_unreadable_stored_preference_should_refuse_it() {
        assert!(serde_json::from_str::<Theme>(r#""sepia""#).is_err());
        assert!(serde_json::from_str::<RefreshInterval>("1").is_err());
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
