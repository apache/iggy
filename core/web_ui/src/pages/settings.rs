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

use dioxus::prelude::*;

use crate::components::{PageHeader, use_settings};
use crate::format;
use crate::settings::{MAX_REFRESH_INTERVAL_MS, MIN_REFRESH_INTERVAL_MS, RefreshInterval, Theme};

/// Preferences for this browser. The theme applies as soon as it is picked,
/// and the refresh interval when it is saved.
#[component]
pub fn WebUiSettings() -> Element {
    let mut settings = use_settings();
    let saved_interval = settings.read().refresh_interval;
    // `None` until the user types, so the field shows the saved interval and
    // follows a save from another tab.
    let mut draft = use_signal(|| None::<String>);
    let interval = draft().unwrap_or_else(|| saved_interval.ms().to_string());
    let parsed = interval.parse::<RefreshInterval>();
    let unchanged = parsed == Ok(saved_interval);
    let invalid = parsed.is_err();

    rsx! {
        PageHeader { title: "Web UI settings" }
        section { class: "settings-section",
            h2 { "Theme" }
            div { class: "segmented", role: "radiogroup", aria_label: "Theme",
                for theme in Theme::ALL {
                    label { key: "{theme.as_str()}",
                        input {
                            r#type: "radio",
                            name: "theme",
                            value: "{theme.as_str()}",
                            checked: settings.read().theme == theme,
                            onchange: move |_| {
                                settings.write().theme = theme;
                                theme.persist();
                            },
                        }
                        span { "{theme.label()}" }
                    }
                }
            }
        }
        section { class: "settings-section",
            h2 { "Refresh interval" }
            p { class: "muted",
                "Every page reloads its data at this interval. From {MIN_REFRESH_INTERVAL_MS} ms to 1 hour."
            }
            form {
                class: "inline-form",
                onsubmit: move |event: FormEvent| {
                    event.prevent_default();
                    if let Ok(refresh_interval) = parsed {
                        settings.write().refresh_interval = refresh_interval;
                        refresh_interval.persist();
                        draft.set(None);
                    }
                },
                input {
                    r#type: "number",
                    min: "{MIN_REFRESH_INTERVAL_MS}",
                    max: "{MAX_REFRESH_INTERVAL_MS}",
                    aria_label: "Refresh interval in milliseconds",
                    value: "{interval}",
                    oninput: move |event| draft.set(Some(event.value())),
                }
                span { class: "muted", "ms" }
                if let Ok(parsed) = parsed {
                    if parsed.ms() >= 1_000 {
                        span { class: "muted", "({format::elapsed(u64::from(parsed.ms()) * 1_000)})" }
                    }
                }
                button { r#type: "submit", disabled: invalid || unchanged, "Save" }
            }
            if let Err(error) = parsed {
                p { class: "form-error", "{error}" }
            }
        }
    }
}
