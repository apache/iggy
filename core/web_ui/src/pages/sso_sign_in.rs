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

use crate::Route;
use crate::api::{ApiClient, ApiError};
use crate::auth::Session;
use crate::components::use_session;
use crate::sso::SsoError;

/// Where the server sends the browser after a single sign-on. The page takes
/// the session and moves on, so the user only sees it when that fails.
/// `attempt` says which sign-in, because other tabs can have one too.
#[component]
pub fn SsoSignIn(attempt: String) -> Element {
    let mut session = use_session();
    let navigator = navigator();
    let mut taken = use_resource(move || {
        let attempt = attempt.clone();
        async move {
            let identity = ApiClient::default().take_sso_session(&attempt).await?;
            // Replaces a session of another account that this browser still has.
            let new_session = Session::from(identity);
            new_session.persist();
            session.set(Some(new_session));
            Ok::<(), ApiError>(())
        }
    });

    let _: Effect = use_effect(move || {
        let next = match &*taken.read() {
            Some(Ok(())) => Route::Overview {},
            // No session waits: it was taken before, or it took too long.
            Some(Err(ApiError::Unauthorized)) => Route::SignIn {
                error: Some(SsoError::LoginExpired),
            },
            Some(Err(_)) | None => return,
        };
        let _: Option<_> = navigator.replace(next);
    });

    let failure = match &*taken.read() {
        Some(Err(ApiError::Unauthorized) | Ok(())) | None => None,
        Some(Err(error)) => Some(error.to_string()),
    };
    // `pending` alone would not render the page again when it changes.
    let retrying = *taken.state().read() == UseResourceState::Pending;
    rsx! {
        main { class: "auth",
            if let Some(message) = failure {
                div { class: "auth-card",
                    h1 { "Could not finish signing in" }
                    p { class: "error-box", "{message}" }
                    button {
                        disabled: retrying,
                        // A restart cancels the request before it. The server
                        // may have given out the session by then.
                        onclick: move |_| {
                            if !taken.pending() {
                                taken.restart();
                            }
                        },
                        "Retry"
                    }
                }
            }
        }
    }
}
