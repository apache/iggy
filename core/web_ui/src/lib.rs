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

//! The Apache Iggy web UI: a Dioxus single-page app that browses an Iggy
//! server over its HTTP API. It runs in the browser as `wasm32-unknown-unknown`.

#![expect(
    clippy::future_not_send,
    reason = "the UI runs on the single browser thread, where dioxus tasks need \
              not be Send, and its futures hold JS promises and dioxus signals"
)]
#![expect(
    clippy::empty_enums,
    reason = "the dioxus #[component] macro emits an empty enum per prop as a \
              compile-time marker for a missing or repeated prop"
)]

mod api;
mod auth;
mod changes;
mod charts;
mod components;
mod config;
mod decode;
mod format;
mod forms;
mod listener;
mod metrics;
mod models;
mod pages;
mod permissions;
mod settings;
mod sso;
mod storage;

use dioxus::prelude::*;

use crate::auth::Session;
use crate::components::{MetricsPath, RefreshTick, SsoOffer};
use crate::config::{ConfigError, RuntimeConfig};
pub(crate) use crate::route::Route;
use crate::settings::UiSettings;

#[expect(
    clippy::volatile_composites,
    reason = "asset! reads its link section as a volatile &[u8]"
)]
const STYLESHEET: Asset = asset!("/assets/main.css");
#[expect(
    clippy::volatile_composites,
    reason = "asset! reads its link section as a volatile &[u8]"
)]
const FAVICON: Asset = asset!("/assets/favicon.svg");
#[expect(
    clippy::volatile_composites,
    reason = "asset! reads its link section as a volatile &[u8]"
)]
const LOGO_ON_DARK: Asset = asset!("/assets/iggy-apache-darkbg.svg");
#[expect(
    clippy::volatile_composites,
    reason = "asset! reads its link section as a volatile &[u8]"
)]
const LOGO_ON_LIGHT: Asset = asset!("/assets/iggy-apache-lightbg.svg");

// An attribute on the enum does not reach the derive output, so the module
// carries it.
#[expect(
    unreachable_code,
    reason = "the dioxus 0.7.10 Routable derive passes a value of an empty \
              error enum, and Rust 1.100 reports that call as unreachable"
)]
mod route {
    use dioxus::prelude::*;

    use crate::pages::{
        Changes, DashboardLayout, MessageOrder, Messages, Metrics, NotFound, Overview, SignIn,
        SignOut, SsoSignIn, StreamPage, Streams, TopicPage, Users, WebUiSettings,
    };
    use crate::sso::SsoError;

    #[derive(Debug, Clone, PartialEq, Eq, Routable)]
    #[rustfmt::skip]
    pub enum Route {
        #[redirect("/", || Route::SignIn { error: None })]
        #[route("/auth/sign-in?:error")]
        SignIn { error: Option<SsoError> },
        #[route("/auth/sso?:attempt")]
        SsoSignIn { attempt: String },
        #[route("/auth/logout")]
        SignOut {},
        #[layout(DashboardLayout)]
            #[redirect("/dashboard", || Route::Overview {})]
            #[route("/dashboard/overview")]
            Overview {},
            #[route("/dashboard/metrics")]
            Metrics {},
            #[route("/dashboard/streams")]
            Streams {},
            #[route("/dashboard/streams/:stream_id")]
            StreamPage { stream_id: u32 },
            #[route("/dashboard/streams/:stream_id/topics/:topic_id")]
            TopicPage { stream_id: u32, topic_id: u32 },
            #[route("/dashboard/streams/:stream_id/topics/:topic_id/partitions/:partition_id/messages?:offset&:direction")]
            Messages { stream_id: u32, topic_id: u32, partition_id: u32, offset: Option<u64>, direction: MessageOrder },
            #[route("/dashboard/settings/users")]
            Users {},
            #[route("/dashboard/settings/webUI")]
            WebUiSettings {},
            #[route("/dashboard/changes")]
            Changes {},
        #[end_layout]
        #[route("/:..segments")]
        NotFound { segments: Vec<String> },
    }
}

/// Starts the app in the browser. The binary is a thin wrapper so that tools
/// such as the license manifest, which only follow library targets, see the
/// crate's dependencies.
pub fn launch() {
    dioxus::launch(App);
}

#[component]
fn App() -> Element {
    let _: Signal<Option<Session>> = use_context_provider(|| Signal::new(Session::restore()));
    let _: RefreshTick = use_context_provider(|| RefreshTick(Signal::new(0)));
    let settings = use_context_provider(|| Signal::new(UiSettings::restore()));
    use_hook(move || settings::follow_other_tabs(settings));
    let MetricsPath(mut metrics_path) = use_context_provider(|| MetricsPath(Signal::new(None)));
    let SsoOffer(mut sso_offer) = use_context_provider(|| SsoOffer(Signal::new(None)));
    // Nothing calls the API until the base URL is known.
    let mut configured = use_resource(move || async move {
        let config = RuntimeConfig::load().await?;
        metrics_path.set(config.metrics_path().map(str::to_owned));
        sso_offer.set(config.single_sign_on().cloned());
        api::set_api_base_url(config.api_url());
        Ok::<(), ConfigError>(())
    });
    let content = match &*configured.read() {
        Some(Ok(())) => rsx! { Router::<Route> {} },
        Some(Err(error)) => rsx! {
            main { class: "auth",
                div { class: "auth-card",
                    h1 { "The web UI could not start" }
                    p { class: "error-box", "{error}" }
                    button { onclick: move |_| configured.restart(), "Retry" }
                }
            }
        },
        None => rsx! {},
    };

    rsx! {
        document::Link { rel: "icon", r#type: "image/svg+xml", href: FAVICON }
        document::Stylesheet { href: STYLESHEET }
        div { class: "app", "data-theme": settings.read().theme.as_str(), {content} }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::pages::MessageOrder;
    use crate::sso::SsoError;

    const MESSAGES: &str = "/dashboard/streams/1/topics/2/partitions/3/messages";

    fn messages(offset: Option<u64>, direction: MessageOrder) -> Route {
        Route::Messages {
            stream_id: 1,
            topic_id: 2,
            partition_id: 3,
            offset,
            direction,
        }
    }

    #[test]
    fn given_svelte_messages_link_when_routing_should_keep_offset_and_order() {
        assert_eq!(
            format!("{MESSAGES}?offset=0&direction=asc")
                .parse::<Route>()
                .ok(),
            Some(messages(Some(0), MessageOrder::OldestFirst))
        );
        assert_eq!(
            format!("{MESSAGES}?offset=40&direction=desc")
                .parse::<Route>()
                .ok(),
            Some(messages(Some(40), MessageOrder::NewestFirst))
        );
    }

    #[test]
    fn given_messages_link_without_a_known_order_when_routing_should_show_newest_first() {
        for query in ["", "?offset=7", "?direction=sideways"] {
            let route = format!("{MESSAGES}{query}").parse::<Route>().ok();
            assert!(
                matches!(
                    route,
                    Some(Route::Messages {
                        direction: MessageOrder::NewestFirst,
                        ..
                    })
                ),
                "{query}: {route:?}"
            );
        }
    }

    #[test]
    fn given_message_order_when_written_to_a_link_should_parse_back() {
        for direction in [MessageOrder::NewestFirst, MessageOrder::OldestFirst] {
            let route = messages(Some(5), direction);
            assert_eq!(route.to_string().parse::<Route>().ok(), Some(route));
        }
    }

    #[test]
    fn given_redirects_of_a_single_sign_on_when_routing_should_reach_their_pages() {
        // Without an ID the server finds no session, and the page says so.
        for (link, attempt) in [("/auth/sso?attempt=a1", "a1"), ("/auth/sso", "")] {
            assert_eq!(
                link.parse::<Route>().ok(),
                Some(Route::SsoSignIn {
                    attempt: attempt.to_owned()
                }),
                "{link}"
            );
        }
        for (link, error) in [
            ("/auth/sign-in", None),
            (
                "/auth/sign-in?error=user_not_allowed",
                Some(SsoError::UserNotAllowed),
            ),
            ("/auth/sign-in?error=other", Some(SsoError::Unknown)),
        ] {
            assert_eq!(
                link.parse::<Route>().ok(),
                Some(Route::SignIn { error }),
                "{link}"
            );
        }
    }

    #[test]
    fn given_svelte_logout_path_when_routing_should_sign_out() {
        assert_eq!(
            "/auth/logout".parse::<Route>().ok(),
            Some(Route::SignOut {})
        );
    }
}
