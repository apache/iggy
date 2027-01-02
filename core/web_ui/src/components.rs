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
use web_sys::HtmlElement;
use web_sys::wasm_bindgen::JsCast;

use crate::api::{ApiClient, ApiError};
use crate::auth::Session;
use crate::metrics::history::{History, NodeKey, Window};
use crate::metrics::poll::Poll;
use crate::models::UserInfoDetails;
use crate::settings::UiSettings;
use crate::sso::SingleSignOn;
use crate::{LOGO_ON_DARK, LOGO_ON_LIGHT, Route};

pub fn use_session() -> Signal<Option<Session>> {
    use_context()
}

/// The signed-in user's details, loaded by the dashboard layout. `None`
/// while loading, `Some(None)` when they could not be read.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CurrentUser(pub Resource<Option<UserInfoDetails>>);

impl CurrentUser {
    /// Whether to offer the metadata change log, `None` while loading. If
    /// the details could not be read, the page opens and the server decides.
    pub fn can_read_metadata_changes(self) -> Option<bool> {
        self.0.read().as_ref().map(|details| {
            details
                .as_ref()
                .is_none_or(UserInfoDetails::can_read_metadata_changes)
        })
    }
}

/// The server's scrape path from the runtime config, `None` when it has
/// metrics off.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetricsPath(pub Signal<Option<String>>);

/// The single sign-on that the runtime config offers, `None` without one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SsoOffer(pub Signal<Option<SingleSignOn>>);

/// What the metrics page keeps while the user is on another page. The layout
/// holds it, so signing out drops what this account could read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetricsState {
    pub history: Signal<History>,
    pub latest: Signal<Option<Poll>>,
    pub node: Signal<Option<NodeKey>>,
    pub window: Signal<Window>,
}

impl MetricsState {
    pub fn new() -> Self {
        Self {
            history: Signal::new(History::default()),
            latest: Signal::new(None),
            node: Signal::new(None),
            window: Signal::new(Window::default()),
        }
    }
}

/// Bumped by the refresh timer and the Refresh button.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RefreshTick(pub Signal<u64>);

/// Cancels a load of `page` that is still running when a dialog opens, and
/// starts it again when the dialog closes. The refresh tick does not start a
/// load under a dialog, but one can start just before it opens, and the first
/// load of a page can still be running. Pages render their dialogs from the
/// loaded data, so that load, if it failed or no longer listed the item, would
/// unmount the dialog. A cancelled resource keeps its last value.
pub fn use_hold_under_dialog<D: 'static, T: 'static>(
    dialog: Signal<Option<D>>,
    mut page: Resource<T>,
) {
    let mut held = use_signal(|| false);
    let _: Effect = use_effect(move || {
        let open = dialog.read().is_some();
        if open && page.pending() {
            page.cancel();
            held.set(true);
        } else if !open && *held.peek() {
            held.set(false);
            // A save that closed the dialog can already have restarted it.
            if !page.pending() {
                page.restart();
            }
        }
    });
}

/// This browser's preferences, restored at start and saved by the settings
/// page.
pub fn use_settings() -> Signal<UiSettings> {
    use_context()
}

pub fn use_api() -> Api {
    Api {
        session: use_session(),
        refresh: use_context::<RefreshTick>().0,
    }
}

/// Builds API clients for the signed-in session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Api {
    session: Signal<Option<Session>>,
    refresh: Signal<u64>,
}

impl Api {
    pub const fn session(&self) -> Signal<Option<Session>> {
        self.session
    }

    /// Calling this inside a resource also subscribes the resource to the
    /// refresh tick, which is how every page reloads its data.
    pub fn client(&self) -> ApiClient {
        let _tick = (self.refresh)();
        ApiClient::tracked(self.session.read().as_ref())
    }
}

/// Both logo variants are rendered and the stylesheet shows the one that
/// suits the theme, so following the system theme needs no script.
#[component]
pub fn Logo(class: String) -> Element {
    rsx! {
        img { class: "{class} logo-on-dark", src: LOGO_ON_DARK, alt: "Apache Iggy" }
        img { class: "{class} logo-on-light", src: LOGO_ON_LIGHT, alt: "Apache Iggy" }
    }
}

/// How many [`Modal`]s are mounted. The dashboard layout makes the sidebar
/// inert while any is open.
#[derive(Debug, Clone, Copy)]
pub struct OpenModals(pub Signal<u32>);

/// Breadcrumbs go in `children`, buttons for the page in `actions`.
#[component]
pub fn PageHeader(title: String, children: Element, actions: Option<Element>) -> Element {
    rsx! {
        header { class: "page-header",
            nav { class: "breadcrumbs", {children} }
            div { class: "title-row",
                h1 { "{title}" }
                if let Some(actions) = actions {
                    div { class: "actions", {actions} }
                }
            }
        }
    }
}

#[component]
pub fn Crumb(to: Route, label: String) -> Element {
    rsx! {
        Link { to, "{label}" }
        span { class: "crumb-separator", "/" }
    }
}

#[component]
pub fn Stat(label: String, value: String) -> Element {
    rsx! {
        div { class: "stat",
            span { class: "stat-label", "{label}" }
            span { class: "stat-value", "{value}" }
        }
    }
}

/// Picks one of `options`, each a value and its text. The browser only hands
/// back text, so an option travels as its index and callers never parse one.
#[component]
pub fn Dropdown<T: Clone + PartialEq + 'static>(
    options: Vec<(T, String)>,
    /// None of the options when the value is not among them.
    selected: Option<T>,
    on_select: EventHandler<T>,
    /// Names the control where no `label` element around it does.
    aria_label: Option<String>,
    #[props(default)] disabled: bool,
) -> Element {
    let values: Vec<T> = options.iter().map(|(value, _)| value.clone()).collect();

    rsx! {
        select {
            aria_label,
            disabled,
            onchange: move |event| {
                if let Some(value) = option_at(&values, &event.value()) {
                    on_select.call(value.clone());
                }
            },
            for (index, (value, text)) in options.iter().enumerate() {
                option {
                    key: "{index}",
                    value: "{index}",
                    selected: selected.as_ref() == Some(value),
                    "{text}"
                }
            }
        }
    }
}

/// The option that the browser names by the index [`Dropdown`] gave it.
fn option_at<'a, T>(values: &'a [T], index: &str) -> Option<&'a T> {
    values.get(index.parse::<usize>().ok()?)
}

#[component]
pub fn Loading() -> Element {
    rsx! {
        p { class: "muted", "Loading…" }
    }
}

/// A dialog over the page. Clicking the backdrop or pressing Escape closes it,
/// except while `busy`: closing drops the form's request, and the page would
/// not reload to show what the server did with it. The page that renders it
/// makes its own content inert, and the layout does the same for the sidebar.
/// Closing returns focus to the element that had it when the dialog opened.
/// A dialog without a field to focus sets `focus_on_open`, so Escape reaches
/// it and Tab starts inside it.
#[component]
pub fn Modal(
    title: String,
    on_close: EventHandler<()>,
    children: Element,
    #[props(default)] busy: bool,
    #[props(default)] wide: bool,
    #[props(default)] focus_on_open: bool,
) -> Element {
    let OpenModals(mut open_modals) = use_context();
    let opener = use_hook(focused_element);
    // Counted after mount, because a write during render warns in Dioxus.
    let _: Effect = use_effect(move || *open_modals.write() += 1);
    use_drop(move || {
        // The layout can drop the count first when it unmounts.
        if let Ok(mut open) = open_modals.try_write() {
            *open = open.saturating_sub(1);
        }
        // Deferred until the page has applied this render, because the
        // opener is still inert while the dialog is being removed.
        if let Some(opener) = opener {
            let _: Task = spawn_forever(async move {
                // Focus only saves the user a step, so a failure is ignored.
                let _: Option<()> = opener.focus().ok();
            });
        }
    });
    let close = move || {
        if !busy {
            on_close.call(());
        }
    };

    rsx! {
        div {
            class: "modal-backdrop",
            onclick: move |_| close(),
            onkeydown: move |event: KeyboardEvent| {
                if event.key() == Key::Escape {
                    close();
                }
            },
            // Focusable, so a click inside keeps focus in the dialog and the
            // backdrop still hears Escape.
            div {
                class: if wide { "modal wide" } else { "modal" },
                role: "dialog",
                aria_modal: "true",
                tabindex: "-1",
                onmounted: move |event| async move {
                    if focus_on_open {
                        focus_on_mount(event).await;
                    }
                },
                onclick: move |event| event.stop_propagation(),
                h2 { "{title}" }
                {children}
            }
        }
    }
}

/// Cancel and submit buttons plus the last error, shared by every form.
#[component]
pub fn FormActions(
    submit_label: String,
    busy: bool,
    error: Option<String>,
    on_cancel: EventHandler<()>,
    #[props(default)] danger: bool,
    #[props(default)] disabled: bool,
) -> Element {
    rsx! {
        if let Some(message) = error {
            p { class: "form-error", "{message}" }
        }
        div { class: "form-actions",
            button {
                class: "secondary",
                r#type: "button",
                disabled: busy,
                onclick: move |_| on_cancel.call(()),
                "Cancel"
            }
            button {
                class: if danger { "danger" },
                r#type: "submit",
                disabled: busy || disabled,
                "{submit_label}"
            }
        }
    }
}

/// Asks the user to retype `confirm_text` before a destructive action runs.
#[component]
pub fn ConfirmDelete(
    title: String,
    confirm_text: String,
    on_confirm: EventHandler<()>,
    on_cancel: EventHandler<()>,
    busy: bool,
    error: Option<String>,
) -> Element {
    let mut typed = use_signal(String::new);
    let matches = *typed.read() == confirm_text;

    rsx! {
        form {
            class: "form",
            onsubmit: move |event: FormEvent| {
                event.prevent_default();
                if matches {
                    on_confirm.call(());
                }
            },
            p { class: "muted",
                "This cannot be undone. Type "
                code { "{confirm_text}" }
                " to confirm."
            }
            input {
                aria_label: "Confirmation",
                autocomplete: "off",
                onmounted: focus_on_mount,
                value: typed,
                oninput: move |event| typed.set(event.value()),
            }
            FormActions {
                submit_label: title,
                busy,
                error,
                on_cancel,
                danger: true,
                disabled: !matches,
            }
        }
    }
}

/// A warning and the button that starts a destructive action.
#[component]
pub fn DangerZone(
    warning: String,
    label: String,
    disabled: bool,
    on_click: EventHandler<()>,
) -> Element {
    rsx! {
        div { class: "danger-zone",
            span { "{warning}" }
            button {
                class: "danger",
                disabled,
                onclick: move |_| on_click.call(()),
                "{label}"
            }
        }
    }
}

/// Renders a failed request. A 401 signs the user out, and a 403 only shows
/// the message.
#[component]
pub fn ErrorView(error: ApiError) -> Element {
    let session = use_session();
    let unauthorized = error == ApiError::Unauthorized;

    // Reactive on the prop, because a mounted view can change from another
    // error to a 401 without remounting.
    let _: Effect = use_effect(use_reactive!(|unauthorized| {
        if unauthorized {
            end_session(session);
        }
    }));

    rsx! {
        div { class: "error-box", "{error}" }
    }
}

/// Focuses the element when it mounts. Browsers honor the `autofocus`
/// attribute only once per page, so a dialog opened later needs this.
pub async fn focus_on_mount(event: MountedEvent) {
    // Focus only saves the user a click, so a failure to focus is ignored.
    let _: Option<()> = event.set_focus(true).await.ok();
}

/// The element that has focus now, if it can take focus again later.
fn focused_element() -> Option<HtmlElement> {
    web_sys::window()?
        .document()?
        .active_element()?
        .dyn_into::<HtmlElement>()
        .ok()
}

/// Signs the user out here and on the server.
pub fn sign_out(session: Signal<Option<Session>>) {
    if session.peek().is_none() {
        return;
    }
    let client = ApiClient::new(session.peek().as_ref());
    end_session(session);
    // Logout does not revoke the bearer, so the token stays valid on the
    // server until `expiry` whether or not this call succeeds. The caller
    // unmounts once the session is gone, so the task must outlive it.
    let _: Task = spawn_forever(async move {
        let _: Option<()> = client.logout().await.ok();
    });
}

/// Drops a session the server no longer accepts. The dashboard layout then
/// redirects to sign-in.
pub fn end_session(mut session: Signal<Option<Session>>) {
    let failed = session.write().take();
    if let Some(failed) = failed {
        failed.forget();
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::{Path, PathBuf};

    use super::*;

    const SOURCE_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/src");
    /// The file that holds [`Dropdown`].
    const COMPONENTS_FILE: &str = "components.rs";

    fn rust_files(directory: &Path) -> Vec<PathBuf> {
        fs::read_dir(directory)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .flat_map(|path| {
                if path.is_dir() {
                    rust_files(&path)
                } else {
                    vec![path]
                }
            })
            .filter(|path| path.extension().is_some_and(|extension| extension == "rs"))
            .collect()
    }

    /// How many `select` elements the `rsx!` of `source` renders itself, leaving
    /// out its tests, which can name one in a string.
    fn raw_selects(source: &str) -> usize {
        let code = source.split("\nmod tests {").next().unwrap_or_default();
        code.lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .flat_map(|line| {
                line.match_indices("select")
                    .map(move |found| (line, found.0))
            })
            .filter(|(line, start)| {
                let (before, rest) = line.split_at(*start);
                let whole_word =
                    !before.ends_with(|last: char| last.is_alphanumeric() || last == '_');
                whole_word && rest["select".len()..].trim_start().starts_with('{')
            })
            .count()
    }

    #[test]
    fn given_every_source_file_when_it_needs_a_dropdown_should_use_the_component() {
        let files = rust_files(Path::new(SOURCE_DIR));
        let raw: Vec<_> = files
            .iter()
            .map(|path| (path, raw_selects(&fs::read_to_string(path).unwrap())))
            .filter(|(_, count)| *count > 0)
            .map(|(path, count)| (path.strip_prefix(SOURCE_DIR).unwrap(), count))
            .collect();
        assert_eq!(
            raw,
            [(Path::new(COMPONENTS_FILE), 1)],
            "render a `Dropdown` instead of a `select`"
        );
    }

    #[test]
    fn given_source_when_counting_selects_should_only_count_elements() {
        assert_eq!(raw_selects("select {\n  div { select{ } }\n}"), 2);
        assert_eq!(raw_selects("a {}\nmod tests {\n  select {"), 0);
        for other in [
            "// select {",
            "on_select {",
            "selected {",
            "select: 1",
            "select(",
        ] {
            assert_eq!(raw_selects(other), 0, "{other}");
        }
    }

    #[test]
    fn given_picked_option_when_reading_its_index_should_return_its_value() {
        let nodes = [None, Some(0), Some(2)];
        assert_eq!(option_at(&nodes, "0"), Some(&None));
        assert_eq!(option_at(&nodes, "2"), Some(&Some(2)));
        for index in ["3", "-1", "", "Overall"] {
            assert_eq!(option_at(&nodes, index), None, "{index}");
        }
    }
}
