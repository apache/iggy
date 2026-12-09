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
use crate::api::ApiError;
use crate::components::{
    Crumb, ErrorView, Loading, PageHeader, Stat, use_api, use_hold_under_dialog,
};
use crate::format;
use crate::forms::{NewStreamForm, NewTopicForm, StreamSettingsForm};
use crate::models::{Stream, StreamDetails};

type StreamsResource = Resource<Result<Vec<Stream>, ApiError>>;
type StreamResource = Resource<Result<StreamDetails, ApiError>>;

#[derive(Debug, Clone, Copy, PartialEq)]
enum StreamDialog {
    NewTopic,
    Settings,
}

#[component]
pub fn Streams() -> Element {
    let api = use_api();
    let mut creating = use_signal(|| false);
    let mut streams = use_resource(move || async move {
        let mut streams = api.client().streams().await?;
        streams.sort_by_key(|stream| stream.id);
        Ok::<_, ApiError>(streams)
    });

    rsx! {
        // Inert under the dialog, so the keyboard cannot reach the page
        // action and replace the open form while its request runs.
        div { inert: if creating() { "true" },
            PageHeader {
                title: "Streams",
                actions: rsx! {
                    button { onclick: move |_| creating.set(true), "New stream" }
                },
            }
            StreamsTable { streams }
        }
        if creating() {
            NewStreamForm {
                on_close: move |()| creating.set(false),
                on_created: move |()| {
                    creating.set(false);
                    streams.restart();
                },
            }
        }
    }
}

/// Reads the list itself, so opening or closing the dialog does not rebuild
/// the rows.
#[component]
fn StreamsTable(streams: StreamsResource) -> Element {
    match &*streams.read() {
        None => rsx! { Loading {} },
        Some(Err(error)) => rsx! { ErrorView { error: error.clone() } },
        Some(Ok(streams)) if streams.is_empty() => rsx! { p { class: "muted", "No streams yet." } },
        Some(Ok(streams)) => rsx! {
            table {
                thead {
                    tr {
                        th { "ID" }
                        th { "Name" }
                        th { class: "num", "Topics" }
                        th { class: "num", "Messages" }
                        th { class: "num", "Size" }
                        th { "Created" }
                    }
                }
                tbody {
                    for stream in streams {
                        tr { key: "{stream.id}",
                            td { "{stream.id}" }
                            td {
                                Link { to: Route::StreamPage { stream_id: stream.id }, "{stream.name}" }
                            }
                            td { class: "num", "{stream.topics_count}" }
                            td { class: "num", "{stream.messages_count}" }
                            td { class: "num", "{stream.size}" }
                            td { {format::timestamp(stream.created_at)} }
                        }
                    }
                }
            }
        },
    }
}

/// Keyed by the route, so a route change mounts a new view. An open dialog
/// then cannot carry the previous stream's name over to the new ID, and the
/// actions wait for the new stream to load.
#[component]
pub fn StreamPage(stream_id: u32) -> Element {
    rsx! {
        StreamView { key: "{stream_id}", stream_id }
    }
}

#[component]
fn StreamView(stream_id: u32) -> Element {
    let api = use_api();
    let mut dialog = use_signal(|| None::<StreamDialog>);
    let mut stream = use_resource(move || async move { api.client().stream(stream_id).await });
    use_hold_under_dialog(dialog, stream);
    let close = move |()| dialog.set(None);
    // Cleared before the reload, so no action opens on the old stream.
    let saved = move |()| {
        dialog.set(None);
        stream.clear();
        stream.restart();
    };

    let body = match &*stream.read() {
        None => rsx! { Loading {} },
        Some(Err(error)) => rsx! { ErrorView { error: error.clone() } },
        Some(Ok(details)) => rsx! {
            // Inert under a dialog, so the keyboard cannot reach a page action
            // and replace the open form while its request runs.
            div { inert: if dialog().is_some() { "true" },
                PageHeader {
                    title: details.name.clone(),
                    actions: rsx! {
                        button {
                            class: "secondary",
                            onclick: move |_| dialog.set(Some(StreamDialog::Settings)),
                            "Settings"
                        }
                        button { onclick: move |_| dialog.set(Some(StreamDialog::NewTopic)), "New topic" }
                    },
                    Crumb { to: Route::Streams {}, label: "Streams" }
                }
                div { class: "stats",
                    Stat { label: "ID", value: details.id.to_string() }
                    Stat { label: "Topics", value: details.topics_count.to_string() }
                    Stat { label: "Messages", value: details.messages_count.to_string() }
                    Stat { label: "Size", value: details.size.clone() }
                    Stat { label: "Created", value: format::timestamp(details.created_at) }
                }
                h2 { "Topics" }
                TopicsTable { stream_id, stream }
            }
            match dialog() {
                Some(StreamDialog::NewTopic) => rsx! {
                    NewTopicForm { stream_id, on_close: close, on_created: saved }
                },
                Some(StreamDialog::Settings) => rsx! {
                    StreamSettingsForm {
                        stream_id,
                        stream_name: details.name.clone(),
                        options: details.options.clone(),
                        on_close: close,
                        on_saved: saved,
                    }
                },
                None => rsx! {},
            }
        },
    };

    rsx! { {body} }
}

/// Reads the stream itself, so opening or closing a dialog does not rebuild
/// the rows.
#[component]
fn TopicsTable(stream_id: u32, stream: StreamResource) -> Element {
    let stream = stream.read();
    let Some(Ok(stream)) = &*stream else {
        return rsx! {};
    };
    if stream.topics.is_empty() {
        return rsx! {
            p { class: "muted", "No topics in this stream." }
        };
    }

    rsx! {
        table {
            thead {
                tr {
                    th { "ID" }
                    th { "Name" }
                    th { class: "num", "Partitions" }
                    th { class: "num", "Messages" }
                    th { class: "num", "Size" }
                    th { "Message expiry" }
                    th { "Created" }
                }
            }
            tbody {
                for topic in &stream.topics {
                    tr { key: "{topic.id}",
                        td { "{topic.id}" }
                        td {
                            Link {
                                to: Route::TopicPage { stream_id, topic_id: topic.id },
                                "{topic.name}"
                            }
                        }
                        td { class: "num", "{topic.partitions_count}" }
                        td { class: "num", "{topic.messages_count}" }
                        td { class: "num", "{topic.size}" }
                        td { {format::message_expiry(&topic.options)} }
                        td { {format::timestamp(topic.created_at)} }
                    }
                }
            }
        }
    }
}
