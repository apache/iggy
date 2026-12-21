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

use std::collections::{BTreeSet, VecDeque};
use std::rc::Rc;

use dioxus::core::Task;
use dioxus::prelude::*;
use gloo_timers::future::TimeoutFuture;
use serde_json::Value;

use crate::api::ApiError;
use crate::auth::Session;
use crate::changes::{
    self, ChangesFilter, DEFAULT_LIMIT, FilterError, MAX_SHOWN, MetadataChangeGroup,
    MetadataChangeRecord, MetadataChangeStatus, Position, ScanError, Start,
};
use crate::components::{
    Api, CurrentUser, Loading, Modal, PageHeader, RefreshTick, end_session, use_api,
};
use crate::format;

const FOLLOW_INTERVAL_MS: u32 = 2_000;
const COPY_FEEDBACK_MS: u32 = 3_000;
const NOT_ALLOWED: &str =
    "Reading metadata changes needs the root user or the global manage servers permission.";

#[component]
pub fn Changes() -> Element {
    let current_user: CurrentUser = use_context();
    let Some(allowed) = current_user.can_read_metadata_changes() else {
        return rsx! {
            PageHeader { title: "Metadata changes" }
            Loading {}
        };
    };

    rsx! {
        PageHeader { title: "Metadata changes" }
        if allowed {
            ChangeLog {}
        } else {
            p { class: "muted", "{NOT_ALLOWED}" }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Order {
    OldestFirst,
    /// Scans to the current end of the log and shows the newest records.
    NewestFirst,
}

impl Order {
    const ALL: [Self; 2] = [Self::NewestFirst, Self::OldestFirst];

    const fn as_str(self) -> &'static str {
        match self {
            Self::OldestFirst => "oldest",
            Self::NewestFirst => "newest",
        }
    }

    const fn label(self) -> &'static str {
        match self {
            Self::OldestFirst => "Oldest first",
            Self::NewestFirst => "Newest first",
        }
    }
}

/// The loaded records in the order the table shows them. Kept apart from
/// [`LogView`], so a status change does not re-render the table.
#[derive(Debug, Default)]
struct Rows {
    /// Newest first for "newest first", oldest first otherwise. Shared, so
    /// rendering a row clones a pointer and an unchanged row compares equal
    /// by pointer.
    records: VecDeque<Rc<MetadataChangeRecord>>,
    /// How many records "newest first" shows. That scan loads everything at
    /// once, so Show more reveals records instead of reading a page.
    visible: Option<usize>,
}

impl Rows {
    const fn newest_first(&self) -> bool {
        self.visible.is_some()
    }

    fn shown(&self) -> impl Iterator<Item = &Rc<MetadataChangeRecord>> {
        self.records.iter().take(self.visible.unwrap_or(usize::MAX))
    }

    fn shown_len(&self) -> usize {
        self.visible.map_or(self.records.len(), |visible| {
            visible.min(self.records.len())
        })
    }

    /// Adds records read after the loaded ones and drops the oldest past
    /// `MAX_SHOWN`. Returns whether it dropped any.
    fn add_newer(&mut self, records: Vec<MetadataChangeRecord>) -> bool {
        let newest_first = self.newest_first();
        for record in records.into_iter().map(Rc::new) {
            if newest_first {
                self.records.push_front(record);
            } else {
                self.records.push_back(record);
            }
        }
        let excess = self.records.len().saturating_sub(MAX_SHOWN);
        if newest_first {
            self.records.truncate(MAX_SHOWN);
        } else {
            drop(self.records.drain(..excess));
        }
        excess > 0
    }
}

/// What the page has loaded and is doing.
#[derive(Debug, Default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "the flags are independent, and any mix of them can hold at once"
)]
struct LogView {
    /// Counts loads, so a read that a newer load replaced drops its answer.
    generation: u64,
    /// The filter the loaded records came from, used to continue reading.
    filter: Option<ChangesFilter>,
    cursor: Option<String>,
    has_more: bool,
    loaded: bool,
    /// Records were dropped to keep at most `MAX_SHOWN`.
    trimmed: bool,
    /// Set when the node that answered "newest first" had not applied the
    /// end it captured. Changes up to this position are missing until a
    /// later read reaches it.
    missing_through: Option<Position>,
    scanned_pages: usize,
    /// The status of the latest answer, cleared when a read fails.
    status: Option<MetadataChangeStatus>,
    canceled: bool,
    /// The latest read failed. Form errors are kept apart, so a later read
    /// that succeeds does not hide that the form still holds a bad filter.
    problem: Option<String>,
    forbidden: bool,
    loading: bool,
    following: bool,
}

/// A read that continues after the loaded records.
struct NextRead {
    generation: u64,
    filter: ChangesFilter,
    after: Option<String>,
}

impl LogView {
    /// Marks the view as loading and returns the read after its cursor, or
    /// `None` while another read runs or there is no cursor.
    fn start_next_read(&mut self) -> Option<NextRead> {
        if self.loading {
            return None;
        }
        let read = NextRead {
            generation: self.generation,
            filter: self.filter.clone()?,
            after: Some(self.cursor.clone()?),
        };
        self.loading = true;
        Some(read)
    }

    /// A status notice. "Retrying" shows only while Follow runs.
    fn notice(&self) -> Option<&'static str> {
        if self.canceled {
            Some("Loading canceled.")
        } else {
            self.status?.message(self.following)
        }
    }

    const fn trim_notice(&self, newest_first: bool) -> Option<&'static str> {
        if !self.trimmed {
            None
        } else if newest_first {
            Some(
                "Older matching changes were left out. Narrow the time range or choose Oldest first to browse further back.",
            )
        } else {
            Some(
                "The earliest loaded changes were dropped to keep the page responsive. Load again to see them.",
            )
        }
    }
}

#[component]
fn ChangeLog() -> Element {
    let api = use_api();
    let RefreshTick(tick) = use_context();
    // The form. Its values, the order too, apply only when they pass
    // validation, and the view keeps the filter it applied.
    let mut order = use_signal(|| Order::OldestFirst);
    let mut since = use_signal(String::new);
    let mut until = use_signal(String::new);
    let mut limit = use_signal(|| DEFAULT_LIMIT.to_string());
    let mut groups = use_signal(BTreeSet::<MetadataChangeGroup>::new);
    let mut form_error = use_signal(|| None::<FilterError>);
    let mut view = use_signal(LogView::default);
    let mut rows = use_signal(Rows::default);
    let mut scan_task = use_signal(|| None::<Task>);
    let mut selected = use_signal(|| None::<Rc<MetadataChangeRecord>>);
    let close = use_callback(move |()| selected.set(None));

    let mut start = move |filter: ChangesFilter, newest_first: bool| {
        if let Some(task) = scan_task.take() {
            task.cancel();
        }
        rows.set(Rows {
            records: VecDeque::new(),
            visible: newest_first.then_some(filter.limit as usize),
        });
        let generation = view.peek().generation + 1;
        view.set(LogView {
            generation,
            filter: Some(filter.clone()),
            loading: true,
            ..LogView::default()
        });
        if newest_first {
            scan_task.set(Some(spawn(scan_newest(api, view, rows, scan_task, filter))));
        } else {
            let read = NextRead {
                generation,
                filter,
                after: None,
            };
            let _: Task = spawn(read_page(api, view, rows, read));
        }
    };

    let mut load =
        move || match read_filter(&since.peek(), &until.peek(), &limit.peek(), &groups.peek()) {
            Ok(filter) => {
                form_error.set(None);
                start(filter, *order.peek() == Order::NewestFirst);
            }
            Err(invalid) => form_error.set(Some(invalid)),
        };

    use_hook(load);

    // The refresh tick and the sidebar's Refresh button read what is new
    // after the loaded records, keeping the filter, the pages read and
    // Follow. A load that failed or found the node behind starts again.
    let first_tick = use_hook(|| *tick.peek());
    let _: Effect = use_effect(move || {
        if tick() == first_tick {
            return;
        }
        let newest_first = rows.peek().newest_first();
        let current = view.peek();
        if current.loading || current.following || current.forbidden {
            return;
        }
        let retry = !current.loaded
            || (current.cursor.is_none() && current.status == Some(MetadataChangeStatus::Behind));
        if retry {
            if let Some(filter) = current.filter.clone() {
                drop(current);
                start(filter, newest_first);
            }
        } else if current.cursor.is_some() && (newest_first || !current.has_more) {
            drop(current);
            let next = view.write().start_next_read();
            if let Some(read) = next {
                let _: Task = spawn(read_page(api, view, rows, read));
            }
        }
    });

    // Following polls from a loop that checks a flag, so stopping never has
    // to cancel the task that is doing the stopping. While the server has
    // more after a cursor that moved, it reads on at once to keep up.
    let _: UseFuture = use_future(move || async move {
        loop {
            TimeoutFuture::new(FOLLOW_INTERVAL_MS).await;
            loop {
                let ready = {
                    let current = view.peek();
                    current.following && !current.loading
                };
                let Some(read) = ready.then(|| view.write().start_next_read()).flatten() else {
                    break;
                };
                let before = read.after.clone();
                read_page(api, view, rows, read).await;
                let current = view.peek();
                let advanced = current.status == Some(MetadataChangeStatus::Ok)
                    && current.has_more
                    && current.cursor != before;
                if !(current.following && advanced) {
                    break;
                }
            }
        }
    });

    let show_more = move |_| {
        if rows.peek().newest_first() {
            let step = view
                .peek()
                .filter
                .as_ref()
                .map_or(DEFAULT_LIMIT, |filter| filter.limit);
            let mut shown = rows.write();
            let total = shown.records.len();
            if let Some(visible) = &mut shown.visible {
                *visible = (*visible + step as usize).min(total);
            }
        } else {
            let next = view.write().start_next_read();
            if let Some(read) = next {
                let _: Task = spawn(read_page(api, view, rows, read));
            }
        }
    };

    let cancel = move |_| {
        // Dropping the scan also aborts its request.
        if let Some(task) = scan_task.take() {
            task.cancel();
            let mut current = view.write();
            current.loading = false;
            current.canceled = true;
        }
    };

    let current = view.read();
    if current.forbidden {
        return rsx! {
            p { class: "muted", "{NOT_ALLOWED}" }
        };
    }
    let loaded_rows = rows.read();
    let newest_first = loaded_rows.newest_first();
    let can_show_more = !current.loading
        && match loaded_rows.visible {
            Some(visible) => visible < loaded_rows.records.len(),
            None => current.cursor.is_some() && current.has_more,
        };
    let following = current.following;
    let can_follow = current.cursor.is_some() || following;

    rsx! {
        div { inert: if selected.read().is_some() { "true" },
            section { class: "form change-filters",
                div { class: "form-row",
                    label {
                        "Order"
                        select {
                            aria_label: "Order",
                            disabled: current.loading,
                            onchange: move |event| {
                                let next = if event.value() == Order::NewestFirst.as_str() {
                                    Order::NewestFirst
                                } else {
                                    Order::OldestFirst
                                };
                                order.set(next);
                                load();
                            },
                            for option_order in Order::ALL {
                                option {
                                    value: option_order.as_str(),
                                    selected: option_order == order(),
                                    "{option_order.label()}"
                                }
                            }
                        }
                    }
                    label {
                        "Since (UTC)"
                        input {
                            r#type: "datetime-local",
                            min: "1970-01-01T00:00",
                            value: since,
                            oninput: move |event| since.set(event.value()),
                        }
                    }
                    label {
                        "Until (UTC)"
                        input {
                            r#type: "datetime-local",
                            min: "1970-01-01T00:00",
                            value: until,
                            oninput: move |event| until.set(event.value()),
                        }
                    }
                    label {
                        "Page size"
                        input {
                            r#type: "number",
                            min: "1",
                            max: "{changes::MAX_LIMIT}",
                            value: limit,
                            oninput: move |event| limit.set(event.value()),
                        }
                    }
                }
                fieldset { class: "permissions",
                    legend { "Groups (none selected means all)" }
                    div { class: "flag-grid",
                        for group in MetadataChangeGroup::ALL {
                            label { class: "checkbox", key: "{group.as_str()}",
                                input {
                                    r#type: "checkbox",
                                    checked: groups.read().contains(&group),
                                    onchange: move |event| {
                                        if event.checked() {
                                            let _: bool = groups.write().insert(group);
                                        } else {
                                            let _: bool = groups.write().remove(&group);
                                        }
                                    },
                                }
                                {group.as_str().replace('_', " ")}
                            }
                        }
                    }
                }
                div { class: "change-actions",
                    button { disabled: current.loading, onclick: move |_| load(), "Load" }
                    button { class: "secondary", disabled: !can_show_more, onclick: show_more, "Show more" }
                    button {
                        class: "secondary",
                        disabled: !can_follow,
                        onclick: move |_| {
                            let mut log = view.write();
                            log.following = !log.following;
                        },
                        if following { "Stop following" } else { "Follow" }
                    }
                    if scan_task.read().is_some() {
                        button { class: "secondary", onclick: cancel, "Cancel" }
                        span { class: "muted", role: "status",
                            "Loading recent changes, {current.scanned_pages} pages read"
                        }
                    }
                    if current.loaded {
                        span { class: "muted",
                            "Showing {loaded_rows.shown_len()} of {loaded_rows.records.len()} loaded changes"
                        }
                    }
                }
                if newest_first {
                    p { class: "muted",
                        "Showing up to {MAX_SHOWN} recent changes. Choose Oldest first to browse from the beginning."
                    }
                }
                if let Some(invalid) = form_error() {
                    p { class: "form-error", "{invalid}" }
                }
                if let Some(problem) = &current.problem {
                    p { class: "form-error", "{problem}" }
                }
                if let Some(notice) = current.notice() {
                    p { class: "muted", role: "status", "{notice}" }
                }
                if current.missing_through.is_some() {
                    p { class: "muted",
                        "The server node that answered has not applied the newest changes yet, so some are missing. Follow or Refresh reads them."
                    }
                }
                if let Some(trim_notice) = current.trim_notice(newest_first) {
                    p { class: "muted", "{trim_notice}" }
                }
            }
            ChangeTable { rows, view, selected }
        }
        if let Some(record) = selected() {
            RecordDetails { record, on_close: close }
        }
    }
}

/// The log's rows. Its own component that reads only the rows, so a
/// keystroke in the filters or a status change during a Follow poll does not
/// diff up to `MAX_SHOWN` rows.
#[component]
fn ChangeTable(
    rows: Signal<Rows>,
    view: Signal<LogView>,
    mut selected: Signal<Option<Rc<MetadataChangeRecord>>>,
) -> Element {
    // Built once, so each row's props compare equal and the row is skipped.
    let select = use_callback(move |record| selected.set(Some(record)));
    let rows = rows.read();

    rsx! {
        table {
            thead {
                tr {
                    th { "Operation" }
                    th { "Time" }
                    th { "Kind" }
                    th { "Actor" }
                    th { "Change" }
                }
            }
            tbody {
                if rows.records.is_empty() {
                    EmptyRow { view }
                }
                for record in rows.shown() {
                    ChangeRow {
                        key: "{record.op}:{record.ordinal}",
                        record: Rc::clone(record),
                        on_select: select,
                    }
                }
            }
        }
    }
}

/// Says why the table is empty. A page can hold no matches and still have
/// more of the log after it, because the server examines a bounded number of
/// entries per request.
#[component]
fn EmptyRow(view: Signal<LogView>) -> Element {
    let current = view.read();
    let message = if current.loading {
        "Loading changes…"
    } else if current.has_more {
        "No matching changes in the part of the log read so far. Show more reads further."
    } else {
        "No changes match these filters."
    };
    rsx! {
        tr {
            td { colspan: "5", class: "muted", "{message}" }
        }
    }
}

/// One row of the log. As its own component it re-renders only when its
/// record changes, so a Follow poll or Show more renders just the new rows.
#[component]
fn ChangeRow(
    record: Rc<MetadataChangeRecord>,
    on_select: EventHandler<Rc<MetadataChangeRecord>>,
) -> Element {
    rsx! {
        tr {
            td {
                span { class: "mono", "{record.op}" }
                span { class: "muted ordinal", "Ordinal {record.ordinal}" }
            }
            td { {format::timestamp(record.timestamp)} }
            td {
                span { class: "badge", {record.kind_label()} }
            }
            td { {actor(&record)} }
            td {
                button {
                    class: "record-button",
                    aria_label: "Inspect {record.kind_label()} at operation {record.op}, ordinal {record.ordinal}",
                    onclick: {
                        let record = Rc::clone(&record);
                        move |_| on_select.call(Rc::clone(&record))
                    },
                    span { {record.summary()} }
                    span { class: "muted", "Details" }
                }
            }
        }
    }
}

/// The record's options with their kind and provenance, when it has any.
struct OptionRow {
    key: String,
    value: String,
    kind: Option<String>,
    explicit: Option<bool>,
}

#[component]
fn RecordDetails(record: Rc<MetadataChangeRecord>, on_close: EventHandler<()>) -> Element {
    let mut feedback = use_signal(String::new);
    let payload = serde_json::to_string_pretty(&*record).unwrap_or_default();
    let options = option_rows(&record);

    let copy = move |text: String, label: String| {
        let _: Task = spawn(async move {
            let message = if copy_to_clipboard(text).await {
                format!("{label} copied")
            } else {
                "Copy is unavailable. You can select and copy the text below.".to_owned()
            };
            feedback.set(message.clone());
            TimeoutFuture::new(COPY_FEEDBACK_MS).await;
            // A newer copy may have replaced the message meanwhile.
            if *feedback.peek() == message {
                feedback.set(String::new());
            }
        });
    };

    rsx! {
        Modal {
            title: record.kind_label(),
            on_close,
            wide: true,
            focus_on_open: true,
            div { class: "inspector",
                p { class: "muted", {record.summary()} }
                dl { class: "details",
                    dt { "Operation" }
                    dd { class: "mono", "{record.op}" }
                    dt { "Record ordinal" }
                    dd { "{record.ordinal}" }
                    dt { "Actor" }
                    dd { {actor(&record)} }
                    dt { "Time" }
                    dd { {format::timestamp_precise(record.timestamp)} }
                }
                if record.fields.get("options_unreadable") == Some(&Value::Bool(true)) {
                    section {
                        h3 { "Options" }
                        p { class: "muted",
                            "This server build cannot read the options stored with this change."
                        }
                    }
                } else if !options.is_empty() {
                    section {
                        h3 { "Options" }
                        for option in options {
                            div { class: "option-row", key: "{option.key}",
                                div { class: "option-heading",
                                    span { class: "mono", "{option.key}" }
                                    if let Some(kind) = &option.kind {
                                        span { class: "badge", "{kind}" }
                                    }
                                    if let Some(explicit) = option.explicit {
                                        span { class: "badge",
                                            if explicit { "Explicit" } else { "Default / derived" }
                                        }
                                    }
                                    button {
                                        class: "secondary small",
                                        aria_label: "Copy {option.key}",
                                        onclick: {
                                            let value = option.value.clone();
                                            let key = option.key;
                                            move |_| copy(value.clone(), key.clone())
                                        },
                                        "Copy value"
                                    }
                                }
                                pre { "{option.value}" }
                            }
                        }
                    }
                }
                section {
                    h3 { "Full payload" }
                    pre { aria_label: "Full JSON payload", "{payload}" }
                    div { class: "change-actions",
                        button {
                            onclick: {
                                move |_| copy(payload.clone(), "Payload".to_owned())
                            },
                            "Copy payload"
                        }
                        span { class: "muted", role: "status", "{feedback}" }
                    }
                }
                div { class: "form-actions",
                    button {
                        r#type: "button",
                        class: "secondary",
                        onclick: move |_| on_close.call(()),
                        "Close"
                    }
                }
            }
        }
    }
}

/// Builds the filter from the form, or says why the server would refuse it.
fn read_filter(
    since: &str,
    until: &str,
    limit: &str,
    groups: &BTreeSet<MetadataChangeGroup>,
) -> Result<ChangesFilter, FilterError> {
    let filter = ChangesFilter {
        groups: groups.clone(),
        since: changes::micros_from_utc_input(since)?,
        until: changes::micros_from_utc_input(until)?,
        limit: limit.trim().parse().unwrap_or(0),
    };
    filter.validate()?;
    Ok(filter)
}

/// Reads one page forward from `read.after`, or from the earliest change.
/// The caller marked the view as loading.
async fn read_page(api: Api, mut view: Signal<LogView>, mut rows: Signal<Rows>, read: NextRead) {
    let query = read.filter.query(Start::Earliest, read.after.as_deref());
    let result = api.client().metadata_changes(&query).await;
    let mut current = view.write();
    if current.generation != read.generation {
        return;
    }
    current.loading = false;
    current.canceled = false;
    let page = match result {
        Ok(page) => page,
        Err(error) => return fail(&mut current, api.session(), error),
    };
    current.loaded = true;
    current.problem = None;
    current.status = Some(page.status);
    match page.status {
        MetadataChangeStatus::Ok => {
            if rows.write().add_newer(page.records) {
                current.trimmed = true;
            }
            let reached = page
                .next
                .as_deref()
                .and_then(|next| next.parse::<Position>().ok());
            if current
                .missing_through
                .is_some_and(|through| reached.is_some_and(|position| position >= through))
            {
                current.missing_through = None;
            }
            current.cursor = page.next;
            current.has_more = page.has_more;
        }
        // The same position is retried, by Follow or by the next Show more.
        MetadataChangeStatus::Behind => {}
        MetadataChangeStatus::Expired | MetadataChangeStatus::Reset => {
            current.cursor = None;
            current.has_more = false;
            current.following = false;
        }
    }
}

/// Loads "newest first" with the scan from `changes::scan_recent`.
async fn scan_newest(
    api: Api,
    mut view: Signal<LogView>,
    mut rows: Signal<Rows>,
    mut scan_task: Signal<Option<Task>>,
    filter: ChangesFilter,
) {
    let client = &api.client();
    let mut progress = view;
    let result = changes::scan_recent(
        &filter,
        MAX_SHOWN,
        |query| async move { client.metadata_changes(&query).await },
        |pages| progress.write().scanned_pages = pages,
    )
    .await;
    scan_task.set(None);
    let mut current = view.write();
    current.loading = false;
    current.loaded = true;
    match result {
        Ok(recent) => {
            current.status = Some(recent.status);
            if recent.status == MetadataChangeStatus::Ok {
                rows.write().records = recent.records.into_iter().rev().map(Rc::new).collect();
                current.cursor = recent.next;
                current.trimmed = recent.trimmed;
                current.missing_through = recent.missing_through;
            }
        }
        Err(ScanError::Read(error)) => fail(&mut current, api.session(), error),
        Err(error) => current.problem = Some(error.to_string()),
    }
}

/// Records a failed read. A 403 only hides the log, while a 401 ends the
/// session and the layout returns to sign-in.
fn fail(current: &mut LogView, session: Signal<Option<Session>>, error: ApiError) {
    current.following = false;
    current.status = None;
    match error {
        ApiError::Forbidden => current.forbidden = true,
        ApiError::Unauthorized => end_session(session),
        other @ (ApiError::NotFound
        | ApiError::Rejected { .. }
        | ApiError::Status { .. }
        | ApiError::Network(_)
        | ApiError::Decode(_)) => current.problem = Some(other.to_string()),
    }
}

fn actor(record: &MetadataChangeRecord) -> String {
    record
        .actor_user_id
        .map_or_else(|| "server".to_owned(), |user_id| format!("user {user_id}"))
}

fn option_rows(record: &MetadataChangeRecord) -> Vec<OptionRow> {
    let Some(Value::Object(options)) = record.fields.get("options") else {
        return Vec::new();
    };
    options
        .iter()
        .map(|(key, option)| {
            let field = option.as_object();
            let value = field.and_then(|field| field.get("value")).unwrap_or(option);
            OptionRow {
                key: key.clone(),
                value: display_value(value),
                kind: field
                    .and_then(|field| field.get("kind"))
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                explicit: field
                    .and_then(|field| field.get("explicit"))
                    .and_then(Value::as_bool),
            }
        })
        .collect()
}

fn display_value(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other @ (Value::Null
        | Value::Bool(_)
        | Value::Number(_)
        | Value::Array(_)
        | Value::Object(_)) => serde_json::to_string_pretty(other).unwrap_or_default(),
    }
}

/// Copies through the browser's clipboard API, which may refuse, for
/// example on a page served over plain HTTP from another host.
async fn copy_to_clipboard(text: String) -> bool {
    let eval = document::eval(
        "const text = await dioxus.recv(); await navigator.clipboard.writeText(text); return true;",
    );
    eval.send(text).is_ok() && eval.await.is_ok()
}
