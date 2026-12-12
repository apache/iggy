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

use dioxus::core::{Task, spawn_forever};
use dioxus::prelude::*;

use gloo_timers::future::TimeoutFuture;

use crate::Route;
use crate::api::{self, ApiClient};
use crate::components::{CurrentUser, Logo, OpenModals, RefreshTick, use_session, use_settings};

use super::topic::UnconfirmedPartitions;

const WAIT_POLL_MS: u32 = 50;

/// Shell for every signed-in page. Without a session it redirects to sign-in.
#[component]
pub fn DashboardLayout() -> Element {
    let mut session = use_session();
    let navigator = navigator();
    let OpenModals(open_modals) = use_context_provider(|| OpenModals(Signal::new(0)));
    let _: UnconfirmedPartitions = use_context_provider(UnconfirmedPartitions::default);
    let settings = use_settings();
    let RefreshTick(mut refresh) = use_context();
    // A memo, so a theme change does not restart the countdown below.
    let interval = use_memo(move || settings.read().refresh_interval);
    // Set by the countdown and the Refresh button, and cleared when the
    // reload starts, so clicks during a slow load start one reload after it.
    let mut refresh_due = use_signal(|| false);

    // Reading the tick restarts the countdown after every reload. Reading the
    // interval means a new one cancels the current wait instead of letting an
    // hour-long one run out first.
    let _countdown = use_resource(move || async move {
        let _tick = refresh();
        TimeoutFuture::new(interval().ms()).await;
        refresh_due.set(true);
    });

    // A tick restarts every page resource. Under a dialog it waits for the
    // dialog to close: pages render their dialogs from the loaded data, so a
    // reload that fails or no longer lists the item would unmount the dialog.
    // That loses typed input, and the notice of a change that can still
    // apply. It also waits for the last reload to finish instead of
    // cancelling it and piling up fetches. Request counts are not reactive,
    // so that wait polls, but only while a reload is due and runs. A form
    // that swaps one dialog for another leaves no dialog open for a moment,
    // so the first poll comes before the first check, and the next dialog
    // cancels this run when it opens.
    let _start_refresh = use_resource(move || async move {
        if !refresh_due() || open_modals() > 0 {
            return;
        }
        loop {
            TimeoutFuture::new(WAIT_POLL_MS).await;
            if api::requests_in_flight() == 0 {
                break;
            }
        }
        refresh_due.set(false);
        refresh += 1;
    });

    let _: Effect = use_effect(move || {
        if session.read().is_none() {
            let _: Option<_> = navigator.replace(Route::SignIn {});
        }
    });

    // Reloads on every refresh tick, so a permission change, such as a
    // `manage_servers` grant, shows without reloading the page.
    let user = use_resource(move || async move {
        let _tick = refresh();
        let user_id = session.read().as_ref()?.user_id;
        let client = ApiClient::tracked(session.read().as_ref());
        client.user(user_id).await.ok()
    });
    let current_user = use_context_provider(|| CurrentUser(user));

    let sign_out = move |_| {
        let client = ApiClient::new(session.peek().as_ref());
        let signed_out = session.write().take();
        if let Some(signed_out) = signed_out {
            signed_out.forget();
        }
        // Logout does not revoke the bearer, so the token stays valid on the
        // server until `expiry` whether or not this call succeeds. The layout
        // unmounts once the session is gone, so the task must outlive it.
        let _: Task = spawn_forever(async move {
            let _: Option<()> = client.logout().await.ok();
        });
    };

    if session.read().is_none() {
        return rsx! {};
    }

    let can_read_changes = current_user.can_read_metadata_changes() == Some(true);
    let username = user
        .read()
        .as_ref()
        .and_then(|user| user.as_ref().map(|user| user.username.clone()))
        .unwrap_or_default();

    rsx! {
        div { class: "dashboard",
            // Inert under a dialog, so the keyboard cannot reach a link or
            // Sign out and unmount a form while its request runs.
            aside { class: "sidebar", inert: if open_modals() > 0 { "true" },
                Logo { class: "sidebar-logo" }
                nav {
                    Link { class: "nav-link", active_class: "active", to: Route::Overview {}, "Overview" }
                    Link { class: "nav-link", active_class: "active", to: Route::Streams {}, "Streams" }
                    Link { class: "nav-link", active_class: "active", to: Route::Users {}, "Users" }
                    if can_read_changes {
                        Link { class: "nav-link", active_class: "active", to: Route::Changes {}, "Metadata changes" }
                    }
                    Link { class: "nav-link", active_class: "active", to: Route::WebUiSettings {}, "Settings" }
                }
                div { class: "sidebar-footer",
                    button {
                        class: "secondary",
                        title: "Reload this page's data now",
                        onclick: move |_| refresh_due.set(true),
                        "Refresh"
                    }
                    span { class: "muted", "{username}" }
                    button { class: "secondary", onclick: sign_out, "Sign out" }
                }
            }
            main { class: "content", Outlet::<Route> {} }
        }
    }
}
