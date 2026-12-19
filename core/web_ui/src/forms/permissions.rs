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

use crate::api::ApiError;
use crate::components::{ErrorView, Loading, use_api};
use crate::models::{Stream, Topic};
use crate::permissions::{
    Flag, GLOBAL_FLAGS, PermissionsDraft, Picked, STREAM_FLAGS, Scope, TOPIC_FLAGS,
};

/// The topics of one stream, tagged with that stream's ID.
type StreamTopics = (u32, Result<Vec<Topic>, ApiError>);

/// Global, per-stream and per-topic checkboxes for a new user's permissions.
/// One stream and one topic are edited at a time, chosen from lists, which
/// reload when `lists_generation` changes. The editor lives in a dialog, and
/// the refresh tick waits while one is open, so the tick does not reload them.
#[component]
pub fn PermissionsEditor(
    draft: Signal<PermissionsDraft>,
    lists_generation: Signal<u32>,
) -> Element {
    let api = use_api();
    let streams = use_resource(move || async move {
        // Read to subscribe, so a new generation reloads the list.
        let _: u32 = lists_generation();
        let mut streams = api.client().streams().await?;
        streams.sort_by_key(|stream| stream.id);
        Ok::<_, ApiError>(streams)
    });
    let mut chosen_stream = use_signal(|| None::<u32>);
    let mut chosen_topic = use_signal(|| None::<u32>);
    let stream = use_memo(move || {
        let streams = streams.read();
        let streams = streams.as_ref()?.as_ref().ok()?;
        chosen_stream()
            .and_then(|chosen| find_by_id(streams, chosen, |stream| stream.id))
            .or_else(|| streams.first())
            .map(|stream| Picked {
                id: stream.id,
                created_at: stream.created_at,
            })
    });
    // Read from the topics list rather than the stream details, which fail
    // as a whole when one topic cannot be shown.
    let topics = use_resource(move || async move {
        let stream_id = stream()?.id;
        let topics = api.client().topics(stream_id).await.map(|mut topics| {
            topics.sort_by_key(|topic| topic.id);
            topics
        });
        Some::<StreamTopics>((stream_id, topics))
    });
    let topic = use_memo(move || {
        let topics = topics.read();
        let topics = topics_of(
            topics.as_ref().and_then(Option::as_ref),
            stream().map(|stream| stream.id),
        )?
        .as_ref()
        .ok()?;
        chosen_topic()
            .and_then(|chosen| find_by_id(topics, chosen, |topic| topic.id))
            .or_else(|| topics.first())
            .map(|topic| Picked {
                id: topic.id,
                created_at: topic.created_at,
            })
    });

    let streams_read = streams.read();
    // Global permissions do not need the stream list, so only the stream
    // section waits for it or shows its error.
    let (stream_list, stream_status) = match &*streams_read {
        None => (&[][..], Some(rsx! { Loading {} })),
        Some(Err(error)) => (&[][..], Some(rsx! { ErrorView { error: error.clone() } })),
        Some(Ok(loaded)) => (loaded.as_slice(), None),
    };
    let customized: Vec<String> = draft
        .read()
        .customized_streams()
        .into_iter()
        .map(|id| {
            find_by_id(stream_list, id, |listed: &Stream| listed.id)
                .map_or_else(|| format!("#{id}"), |listed| listed.name.clone())
        })
        .collect();
    let topics_read = topics.read();

    rsx! {
        fieldset { class: "permissions",
            legend { "Global permissions" }
            div { class: "flag-grid",
                for flag in GLOBAL_FLAGS.iter() {
                    FlagCheckbox {
                        key: "{flag.key}",
                        flag,
                        draft,
                        scope: Scope::Global,
                        granted: draft.read().global_grants(flag.key),
                        on_change: move |granted| draft.write().set_global(flag.key, granted),
                    }
                }
            }
        }
        fieldset { class: "permissions",
            legend { "Stream permissions" }
            if let Some(status) = stream_status {
                {status}
            } else if stream_list.is_empty() {
                p { class: "muted", "There are no streams to grant permissions on." }
            } else {
                select {
                    aria_label: "Stream",
                    onchange: move |event| {
                        chosen_stream.set(event.value().parse().ok());
                        chosen_topic.set(None);
                    },
                    for listed in stream_list {
                        option {
                            key: "{listed.id}",
                            value: "{listed.id}",
                            selected: stream().is_some_and(|stream| stream.id == listed.id),
                            "{listed.name}"
                        }
                    }
                }
                if let Some(stream) = stream() {
                    div { class: "flag-grid",
                        for flag in STREAM_FLAGS.iter() {
                            FlagCheckbox {
                                key: "{flag.key}",
                                flag,
                                draft,
                                scope: Scope::Stream(stream),
                                granted: draft.read().stream_grants(stream, flag.key),
                                on_change: move |granted| draft.write().set_stream(stream, flag.key, granted),
                            }
                        }
                    }
                }
                if !customized.is_empty() {
                    p { class: "muted", "Custom permissions on: {customized.join(\", \")}" }
                }
            }
        }
        if let Some(stream) = stream() {
            fieldset { class: "permissions",
                legend { "Topic permissions" }
                match topics_of(topics_read.as_ref().and_then(Option::as_ref), Some(stream.id)) {
                    None => rsx! { Loading {} },
                    Some(Err(error)) => rsx! { ErrorView { error: error.clone() } },
                    Some(Ok(loaded)) if loaded.is_empty() => rsx! {
                        p { class: "muted", "This stream has no topics." }
                    },
                    Some(Ok(loaded)) => rsx! {
                        select {
                            aria_label: "Topic",
                            onchange: move |event| chosen_topic.set(event.value().parse().ok()),
                            for listed in loaded {
                                option {
                                    key: "{listed.id}",
                                    value: "{listed.id}",
                                    selected: topic().is_some_and(|topic| topic.id == listed.id),
                                    "{listed.name}"
                                }
                            }
                        }
                        if let Some(topic) = topic() {
                            div { class: "flag-grid",
                                for flag in TOPIC_FLAGS.iter() {
                                    FlagCheckbox {
                                        key: "{flag.key}",
                                        flag,
                                        draft,
                                        scope: Scope::Topic { stream, topic },
                                        granted: draft.read().topic_grants(stream.id, topic, flag.key),
                                        on_change: move |granted| draft.write().set_topic(stream.id, topic, flag.key, granted),
                                    }
                                }
                            }
                        }
                    },
                }
            }
        }
    }
}

/// A flag's checkbox. A flag that a broader grant already gives shows as
/// granted and cannot be changed, as the server would grant it anyway.
#[component]
fn FlagCheckbox(
    flag: &'static Flag,
    draft: Signal<PermissionsDraft>,
    scope: Scope,
    granted: bool,
    on_change: EventHandler<bool>,
) -> Element {
    let implied = draft.read().implies(flag, scope);
    rsx! {
        label { class: "checkbox",
            input {
                r#type: "checkbox",
                checked: implied || granted,
                disabled: implied,
                onchange: move |event| on_change.call(event.checked()),
            }
            "{flag.label}"
        }
    }
}

/// Finds an item by ID in a list sorted by ID.
fn find_by_id<T>(items: &[T], id: u32, item_id: impl Fn(&T) -> u32) -> Option<&T> {
    items
        .binary_search_by_key(&id, item_id)
        .ok()
        .map(|index| &items[index])
}

/// The loaded topics when they belong to `stream_id`. A resource keeps its
/// last value while it reloads, so after a stream change the old stream's
/// topics stay until the new ones arrive, and a click on them would grant on
/// the wrong topic.
fn topics_of(
    loaded: Option<&StreamTopics>,
    stream_id: Option<u32>,
) -> Option<&Result<Vec<Topic>, ApiError>> {
    match loaded {
        Some((owner, topics)) if Some(*owner) == stream_id => Some(topics),
        _ => None,
    }
}
