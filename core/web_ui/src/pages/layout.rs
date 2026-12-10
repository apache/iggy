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

use crate::components::{OpenModals, api_client, use_session};
use crate::{LOGO, Route};

use super::topic::UnconfirmedPartitions;

/// Shell for every signed-in page. Without a session it redirects to sign-in.
#[component]
pub fn DashboardLayout() -> Element {
    let mut session = use_session();
    let navigator = navigator();
    let OpenModals(open_modals) = use_context_provider(|| OpenModals(Signal::new(0)));
    let _: UnconfirmedPartitions = use_context_provider(UnconfirmedPartitions::default);

    let _: Effect = use_effect(move || {
        if session.read().is_none() {
            let _: Option<_> = navigator.replace(Route::SignIn {});
        }
    });

    let user = use_resource(move || async move {
        let user_id = session.read().as_ref()?.user_id;
        api_client(session).user(user_id).await.ok()
    });

    let sign_out = move |_| {
        let client = api_client(session);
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
                img { class: "sidebar-logo", src: LOGO, alt: "Apache Iggy" }
                nav {
                    Link { class: "nav-link", active_class: "active", to: Route::Overview {}, "Overview" }
                    Link { class: "nav-link", active_class: "active", to: Route::Streams {}, "Streams" }
                    Link { class: "nav-link", active_class: "active", to: Route::Users {}, "Users" }
                }
                div { class: "sidebar-footer",
                    span { class: "muted", "{username}" }
                    button { class: "secondary", onclick: sign_out, "Sign out" }
                }
            }
            main { class: "content", Outlet::<Route> {} }
        }
    }
}
