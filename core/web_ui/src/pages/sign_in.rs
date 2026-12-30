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
use crate::api::ApiClient;
use crate::auth::Session;
use crate::components::{Logo, SsoOffer, use_session};
use crate::models::LoginUser;
use crate::sso::SsoError;

/// `error` says why a single sign-on came back without a session.
#[component]
pub fn SignIn(error: Option<SsoError>) -> Element {
    let mut session = use_session();
    let SsoOffer(sso_offer) = use_context();
    let navigator = navigator();
    let mut username = use_signal(String::new);
    let mut password = use_signal(String::new);
    let mut failure = use_signal(|| None::<String>);
    let mut submitting = use_signal(|| false);

    // Another tab can sign in as somebody else. That must not hide why the
    // single sign-on of this tab failed.
    let shows_failure = error.is_some();
    let _: Effect = use_effect(use_reactive!(|shows_failure| {
        if !shows_failure && session.read().is_some() {
            let _: Option<_> = navigator.replace(Route::Overview {});
        }
    }));

    let submit = move |event: FormEvent| async move {
        event.prevent_default();
        submitting.set(true);
        let credentials = LoginUser {
            username: username(),
            password: password(),
        };
        let result = ApiClient::default().login(&credentials).await;
        submitting.set(false);

        match result {
            Ok(identity) => {
                let new_session = Session::from(identity);
                new_session.persist();
                session.set(Some(new_session));
                let _: Option<_> = navigator.replace(Route::Overview {});
            }
            Err(error) => failure.set(Some(error.to_string())),
        }
    };

    // A password attempt is newer than the sign-in that the link describes.
    let message = failure().or_else(|| error.map(|error| error.message().to_owned()));

    rsx! {
        main { class: "auth",
            form { class: "auth-card", onsubmit: submit,
                Logo { class: "auth-logo" }
                label {
                    "Username"
                    input {
                        name: "username",
                        autocomplete: "username",
                        required: true,
                        value: username,
                        oninput: move |event| username.set(event.value()),
                    }
                }
                label {
                    "Password"
                    input {
                        name: "password",
                        r#type: "password",
                        autocomplete: "current-password",
                        required: true,
                        value: password,
                        oninput: move |event| password.set(event.value()),
                    }
                }
                if let Some(message) = message {
                    p { class: "form-error", "{message}" }
                }
                button { r#type: "submit", disabled: submitting(), "Sign in" }
                if let Some(offer) = &*sso_offer.read() {
                    // A link and not a router link, because the server serves it.
                    a { class: "sso-link", href: "{offer.login_url}",
                        "Sign in with {offer.display_name}"
                    }
                }
            }
        }
    }
}
