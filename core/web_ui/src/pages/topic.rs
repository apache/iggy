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

use std::collections::HashMap;

use dioxus::prelude::*;

use crate::Route;
use crate::api::ApiError;
use crate::components::{
    Crumb, ErrorView, Loading, PageHeader, Stat, use_api, use_hold_under_dialog,
};
use crate::format;
use crate::forms::{AddPartitionsForm, DeletePartitionsForm, TopicSettingsForm};
use crate::models::TopicDetails;

use super::MessageOrder;

type TopicResource = Resource<Result<TopicDetails, ApiError>>;

/// Partition changes whose outcome is unknown, as the partitions count each
/// would leave, by stream and topic ID. A primary read cannot settle such a
/// change, because it can still commit later. So the topic's partition
/// actions stay off until the count shows the change or the page reloads.
#[derive(Debug, Clone, Copy, Default)]
pub struct UnconfirmedPartitions(Signal<HashMap<(u32, u32), u32>>);

#[derive(Debug, Clone, Copy, PartialEq)]
enum TopicDialog {
    Settings,
    AddPartitions,
    DeletePartitions,
}

/// Keyed by the route, so a route change mounts a new view. An open dialog
/// then cannot carry the previous topic's name over to the new IDs, and the
/// actions wait for the new topic to load.
#[component]
pub fn TopicPage(stream_id: u32, topic_id: u32) -> Element {
    rsx! {
        TopicView { key: "{stream_id}/{topic_id}", stream_id, topic_id }
    }
}

#[component]
fn TopicView(stream_id: u32, topic_id: u32) -> Element {
    let api = use_api();
    let mut dialog = use_signal(|| None::<TopicDialog>);
    let UnconfirmedPartitions(mut unconfirmed_partitions) = use_context();
    let key = (stream_id, topic_id);
    let mut from_primary = use_signal(|| unconfirmed_partitions.peek().contains_key(&key));
    let mut topic = use_resource(move || async move {
        let client = api.client();
        if from_primary() {
            client.topic_from_primary(stream_id, topic_id).await
        } else {
            client.topic(stream_id, topic_id).await
        }
    });
    use_hold_under_dialog(dialog, topic);
    // Cleared before each reload after a change, so no action opens on an
    // old count. The refresh tick does not run under an open dialog.
    let mut reload = move || {
        topic.clear();
        if from_primary() {
            topic.restart();
        } else {
            from_primary.set(true);
        }
    };
    let close = move |()| dialog.set(None);
    let saved = move |()| {
        dialog.set(None);
        topic.clear();
        topic.restart();
    };
    let unconfirmed = move |expected: u32| {
        let _: Option<u32> = unconfirmed_partitions.write().insert(key, expected);
        dialog.set(None);
        reload();
    };
    let _: Effect = use_effect(move || {
        if let Some(Ok(details)) = &*topic.read()
            && unconfirmed_partitions.peek().get(&key) == Some(&details.partitions_count)
        {
            let _: Option<u32> = unconfirmed_partitions.write().remove(&key);
        }
    });

    let body = match &*topic.read() {
        None => rsx! { Loading {} },
        Some(Err(error)) => rsx! { ErrorView { error: error.clone() } },
        Some(Ok(details)) => {
            let unresolved = unconfirmed_partitions.read().get(&key).copied();
            rsx! {
                // Inert under a dialog, so the keyboard cannot reach a page action
                // and replace the open form while its request runs.
                div { inert: if dialog().is_some() { "true" },
                    PageHeader {
                        title: details.name.clone(),
                        actions: rsx! {
                            button {
                                class: "secondary",
                                onclick: move |_| dialog.set(Some(TopicDialog::Settings)),
                                "Settings"
                            }
                            button {
                                class: "secondary",
                                disabled: unresolved.is_some(),
                                onclick: move |_| dialog.set(Some(TopicDialog::DeletePartitions)),
                                "Delete partitions"
                            }
                            button {
                                disabled: unresolved.is_some(),
                                onclick: move |_| dialog.set(Some(TopicDialog::AddPartitions)),
                                "Add partitions"
                            }
                        },
                        Crumb { to: Route::Streams {}, label: "Streams" }
                        Crumb { to: Route::StreamPage { stream_id }, label: format!("Stream {stream_id}") }
                    }
                    if let Some(expected) = unresolved {
                        div { class: "notice",
                            p {
                                "A partition change is not confirmed, and it can still apply. "
                                "Adding and deleting partitions stay off until the topic shows "
                                "{expected} partitions or you reload the page."
                            }
                            button { class: "secondary", onclick: move |_| reload(), "Check again" }
                        }
                    }
                    div { class: "stats",
                        Stat { label: "ID", value: details.id.to_string() }
                        Stat { label: "Partitions", value: details.partitions_count.to_string() }
                        Stat { label: "Messages", value: details.messages_count.to_string() }
                        Stat { label: "Size", value: details.size.clone() }
                        Stat { label: "Message expiry", value: format::message_expiry(&details.options) }
                        Stat { label: "Max size", value: format::max_topic_size(&details.options) }
                        Stat { label: "Compression", value: format::compression_algorithm(&details.options) }
                        Stat { label: "Created", value: format::timestamp(details.created_at) }
                    }
                    h2 { "Partitions" }
                    PartitionsTable { stream_id, topic_id, topic }
                }
                match dialog() {
                    Some(TopicDialog::Settings) => rsx! {
                        TopicSettingsForm {
                            stream_id,
                            topic_id,
                            topic_name: details.name.clone(),
                            options: details.options.clone(),
                            on_close: close,
                            on_saved: saved,
                        }
                    },
                    Some(TopicDialog::AddPartitions) => rsx! {
                        AddPartitionsForm {
                            stream_id,
                            topic_id,
                            partitions_count: details.partitions_count,
                            on_close: close,
                            on_saved: saved,
                            on_unconfirmed: unconfirmed,
                        }
                    },
                    Some(TopicDialog::DeletePartitions) => rsx! {
                        DeletePartitionsForm {
                            stream_id,
                            topic_id,
                            topic_name: details.name.clone(),
                            partitions_count: details.partitions_count,
                            on_close: close,
                            on_saved: saved,
                            on_unconfirmed: unconfirmed,
                        }
                    },
                    None => rsx! {},
                }
            }
        }
    };

    rsx! { {body} }
}

/// Reads the topic itself, so opening or closing a dialog does not rebuild
/// the rows.
#[component]
fn PartitionsTable(stream_id: u32, topic_id: u32, topic: TopicResource) -> Element {
    let topic = topic.read();
    let Some(Ok(topic)) = &*topic else {
        return rsx! {};
    };

    rsx! {
        table {
            thead {
                tr {
                    th { "ID" }
                    th { class: "num", "Current offset" }
                    th { class: "num", "Segments" }
                    th { class: "num", "Messages" }
                    th { class: "num", "Size" }
                    th { "Created" }
                    th {}
                }
            }
            tbody {
                for partition in &topic.partitions {
                    tr { key: "{partition.id}",
                        td { "{partition.id}" }
                        td { class: "num", "{partition.current_offset}" }
                        td { class: "num", "{partition.segments_count}" }
                        td { class: "num", "{partition.messages_count}" }
                        td { class: "num", "{partition.size}" }
                        td { {format::timestamp(partition.created_at)} }
                        td {
                            Link {
                                to: Route::Messages {
                                    stream_id,
                                    topic_id,
                                    partition_id: partition.id,
                                    offset: None,
                                    direction: MessageOrder::default(),
                                },
                                "Browse messages"
                            }
                        }
                    }
                }
            }
        }
    }
}
