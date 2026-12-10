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

use crate::api::{ApiClient, ApiError};
use crate::components::{FormActions, Modal, api_client, focus_on_mount, use_session};
use crate::models::{CreateUser, ROOT_USER_ID, UserInfo, UserStatus, UserUpdate};
use crate::permissions::{Listed, PermissionsDraft};

use super::permissions::PermissionsEditor;
use super::{Password, UnconfirmedChange, Username, run_request};

const REPLACED_GRANTS: &str = "Some streams or topics were deleted or replaced after you picked \
    them, so their permissions were cleared. Check the stream and topic permissions again.";

#[component]
pub fn NewUserForm(on_close: EventHandler<()>, on_created: EventHandler<()>) -> Element {
    let session = use_session();
    let mut username = use_signal(String::new);
    let mut password = use_signal(String::new);
    let status = use_signal(|| UserStatus::Active);
    let mut draft = use_signal(PermissionsDraft::default);
    // Bumped to make the editor reload its stream and topic lists.
    let mut lists_generation = use_signal(|| 0_u32);
    let busy = use_signal(|| false);
    let mut error = use_signal(|| None::<String>);

    let submit = move |event: FormEvent| async move {
        event.prevent_default();
        let parsed = username
            .read()
            .parse::<Username>()
            .map_err(|invalid| invalid.to_string())
            .and_then(|username| {
                let password = password
                    .read()
                    .parse::<Password>()
                    .map_err(|invalid| invalid.to_string())?;
                Ok((username, password))
            });
        let (Username(valid_username), Password(valid_password)) = match parsed {
            Ok(parsed) => parsed,
            Err(invalid) => {
                error.set(Some(invalid));
                return;
            }
        };
        let picked = draft();
        let user = CreateUser {
            username: valid_username,
            password: valid_password,
            status: status(),
            permissions: picked.to_json(),
        };
        let client = api_client(session);
        let request = async {
            let listed = listed_now(&client, &picked).await?;
            let mut checked = picked.clone();
            if checked.drop_replaced(&listed) {
                return Ok(Some(checked));
            }
            client.create_user(&user).await.map(|()| None)
        };
        match run_request(session, busy, error, request).await {
            Ok(None) => on_created.call(()),
            Ok(Some(checked)) => {
                draft.set(checked);
                lists_generation += 1;
                error.set(Some(REPLACED_GRANTS.to_owned()));
            }
            Err(_) => {}
        }
    };

    rsx! {
        Modal { title: "New user", on_close, busy: busy(), wide: true,
            form { class: "form", onsubmit: submit,
                fieldset { class: "form-fields", disabled: busy(),
                    div { class: "form-row",
                        label {
                            "Username"
                            input {
                                required: true,
                                onmounted: focus_on_mount,
                                autocomplete: "off",
                                value: username,
                                oninput: move |event| username.set(event.value()),
                            }
                        }
                        label {
                            "Password"
                            input {
                                r#type: "password",
                                required: true,
                                autocomplete: "new-password",
                                value: password,
                                oninput: move |event| password.set(event.value()),
                            }
                        }
                        StatusSelect { status }
                    }
                    PermissionsEditor { draft, lists_generation }
                }
                FormActions {
                    submit_label: "Create",
                    busy: busy(),
                    error: error(),
                    on_cancel: on_close,
                }
            }
        }
    }
}

#[component]
pub fn EditUserForm(
    user: UserInfo,
    on_close: EventHandler<()>,
    on_saved: EventHandler<()>,
) -> Element {
    let session = use_session();
    let user_id = user.id;
    // Taken once at mount, so a refreshed `user` cannot make an untouched
    // field look edited and revert someone else's change.
    let initial_username = use_signal(|| user.username.clone());
    let initial_status = use_signal(|| user.status);
    // The server reuses the ID of a deleted user, so the creation time tells
    // whether the account is still the one the form opened on.
    let opened_created_at = use_signal(|| user.created_at);
    let mut username = use_signal(|| user.username.clone());
    let status = use_signal(|| user.status);
    let busy = use_signal(|| false);
    let mut error = use_signal(|| None::<String>);
    let mut replaced = use_signal(|| false);

    let submit = move |event: FormEvent| async move {
        event.prevent_default();
        let Username(next_username) = match username.read().parse::<Username>() {
            Ok(username) => username,
            Err(invalid) => {
                error.set(Some(invalid.to_string()));
                return;
            }
        };
        let update = UserUpdate {
            username: (next_username != *initial_username.read()).then_some(next_username),
            status: (status() != initial_status()).then_some(status()),
        };
        if update == UserUpdate::default() {
            on_close.call(());
            return;
        }
        let client = api_client(session);
        let request = async {
            match client.user(user_id).await {
                Ok(current) if current.created_at == opened_created_at() => {}
                Ok(_) | Err(ApiError::NotFound) => return Ok(false),
                Err(failure) => return Err(failure),
            }
            client.update_user(user_id, &update).await.map(|()| true)
        };
        match run_request(session, busy, error, request).await {
            Ok(true) => on_saved.call(()),
            Ok(false) => replaced.set(true),
            Err(_) => {}
        }
    };

    if replaced() {
        // Closing reloads the list, so the operator sees the account that now
        // has this ID before editing it.
        return rsx! {
            UnconfirmedChange {
                title: "Edit user {user.username}",
                error: "This account was deleted or replaced after the form opened, so nothing was saved.".to_owned(),
                hint: "Close the form and open the user again.",
                on_close: on_saved,
            }
        };
    }

    rsx! {
        Modal { title: "Edit user {user.username}", on_close, busy: busy(),
            form { class: "form", onsubmit: submit,
                fieldset { class: "form-fields", disabled: busy(),
                    label {
                        "Username"
                        input {
                            required: true,
                            onmounted: focus_on_mount,
                            value: username,
                            oninput: move |event| username.set(event.value()),
                        }
                    }
                    if user_id != ROOT_USER_ID {
                        StatusSelect { status }
                    }
                }
                FormActions {
                    submit_label: "Save",
                    busy: busy(),
                    error: error(),
                    on_cancel: on_close,
                }
            }
        }
    }
}

/// The creation times of the streams and topics `draft` grants on, as the
/// server lists them now.
async fn listed_now(client: &ApiClient, draft: &PermissionsDraft) -> Result<Listed, ApiError> {
    let mut listed = Listed::default();
    if draft.customized_streams().is_empty() {
        return Ok(listed);
    }
    listed.streams = client
        .streams()
        .await?
        .into_iter()
        .map(|stream| (stream.id, stream.created_at))
        .collect();
    for stream_id in draft.streams_with_topic_grants() {
        let topics = match client.topics(stream_id).await {
            Ok(topics) => topics,
            Err(ApiError::NotFound) => continue,
            Err(failure) => return Err(failure),
        };
        listed.topics.extend(
            topics
                .into_iter()
                .map(|topic| ((stream_id, topic.id), topic.created_at)),
        );
    }
    Ok(listed)
}

#[component]
fn StatusSelect(status: Signal<UserStatus>) -> Element {
    rsx! {
        label {
            "Status"
            select {
                onchange: move |event| {
                    if let Ok(next) = event.value().parse() {
                        status.set(next);
                    }
                },
                for option_status in UserStatus::ALL {
                    option {
                        value: option_status.as_str(),
                        selected: option_status == status(),
                        "{option_status.label()}"
                    }
                }
            }
        }
    }
}
