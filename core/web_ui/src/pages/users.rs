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

use std::cmp::Ordering;

use dioxus::prelude::*;

use crate::api::ApiError;
use crate::components::{ErrorView, Loading, PageHeader, use_api, use_hold_under_dialog};
use crate::format;
use crate::forms::{EditUserForm, NewUserForm};
use crate::models::{ROOT_USER_ID, UserInfo, UserStatus};

/// Users fetched per request, so the first rows show before the rest load.
const USERS_PER_REQUEST: u32 = 100;
/// Rows the table shows at once.
const ROWS_PER_PAGE: usize = 50;

#[derive(Debug, Clone, Copy, PartialEq)]
enum UserDialog {
    New,
    Edit(u32),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SortColumn {
    Id,
    Username,
    Status,
    Created,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Sort {
    column: SortColumn,
    descending: bool,
}

impl Default for Sort {
    fn default() -> Self {
        Self {
            column: SortColumn::Id,
            descending: false,
        }
    }
}

impl Sort {
    /// A click on a column's header sorts by it ascending, and a second click
    /// reverses it.
    fn clicked(self, column: SortColumn) -> Self {
        Self {
            column,
            descending: self.column == column && !self.descending,
        }
    }

    /// Ties fall back to the ID, so the order never depends on load order.
    fn compare(self, left: &UserInfo, right: &UserInfo) -> Ordering {
        let by_column = match self.column {
            SortColumn::Id => Ordering::Equal,
            SortColumn::Username => left
                .username
                .to_lowercase()
                .cmp(&right.username.to_lowercase())
                .then_with(|| left.username.cmp(&right.username)),
            SortColumn::Status => left.status.as_str().cmp(right.status.as_str()),
            SortColumn::Created => left.created_at.cmp(&right.created_at),
        };
        let ordering = by_column.then(left.id.cmp(&right.id));
        if self.descending {
            ordering.reverse()
        } else {
            ordering
        }
    }

    fn aria(self, column: SortColumn) -> &'static str {
        match (self.column == column, self.descending) {
            (false, _) => "none",
            (true, false) => "ascending",
            (true, true) => "descending",
        }
    }
}

/// The users loaded so far, in ID order, and whether that is all of them.
#[derive(Debug, Clone, Default, PartialEq)]
struct LoadedUsers {
    users: Vec<UserInfo>,
    complete: bool,
}

#[component]
pub fn Users() -> Element {
    let api = use_api();
    let mut session = api.session();
    let mut search = use_signal(String::new);
    let sort = use_signal(Sort::default);
    let mut page = use_signal(|| 0_usize);
    let mut dialog = use_signal(|| None::<UserDialog>);
    let mut loaded = use_signal(LoadedUsers::default);
    // Loads the users a page at a time. The first load shows each page as it
    // arrives, so a server with many accounts does not hold back the first
    // rows. A refresh keeps the shown list until the new one is complete, so
    // the table does not empty on every tick.
    let mut loader = use_resource(move || async move {
        let client = api.client();
        let refreshing = loaded.peek().complete;
        let mut walked = Vec::new();
        if !refreshing {
            loaded.set(LoadedUsers::default());
        }
        let mut cursor: Option<String> = None;
        loop {
            let users_page = client
                .users_page(USERS_PER_REQUEST, cursor.as_deref())
                .await?;
            if refreshing {
                walked.extend(users_page.items);
            } else {
                loaded.write().users.extend(users_page.items);
            }
            match users_page.next {
                None => {
                    // Set only on a change, so an unchanged tick does not
                    // filter and sort the whole list again.
                    if refreshing {
                        if loaded.peek().users != walked {
                            loaded.set(LoadedUsers {
                                users: walked,
                                complete: true,
                            });
                        }
                    } else {
                        loaded.write().complete = true;
                    }
                    return Ok::<_, ApiError>(());
                }
                Some(next) if cursor.as_ref() == Some(&next) => {
                    return Err(ApiError::Decode(
                        "the server answered the page cursor it was sent".to_owned(),
                    ));
                }
                Some(next) => cursor = Some(next),
            }
        }
    });
    use_hold_under_dialog(dialog, loader);
    let shown = use_memo(move || {
        let query = search.read().trim().to_lowercase();
        visible_users(&loaded.read().users, &query, sort())
    });
    let close = move |()| dialog.set(None);
    let saved = move |()| {
        let edited_self = matches!(
            (dialog(), session.read().as_ref()),
            (Some(UserDialog::Edit(user_id)), Some(signed_in)) if signed_in.user_id == user_id
        );
        dialog.set(None);
        // Cleared before the reload, so Edit cannot open on an old user.
        loaded.set(LoadedUsers::default());
        loader.clear();
        loader.restart();
        // A save does not reload the sidebar's username, so rewriting the
        // session reloads it at once after a self-rename.
        if edited_self {
            drop(session.write());
        }
    };

    let list = loaded.read();
    let body = match &*loader.read() {
        Some(Err(error)) => rsx! { ErrorView { error: error.clone() } },
        _ if list.users.is_empty() && !list.complete => rsx! { Loading {} },
        _ => {
            let shown = shown.read();
            let pages = shown.len().div_ceil(ROWS_PER_PAGE).max(1);
            let page_index = page().min(pages - 1);
            let rows = shown
                .iter()
                .skip(page_index * ROWS_PER_PAGE)
                .take(ROWS_PER_PAGE)
                .map(|&index| &list.users[index]);
            let loading_note = if list.complete { "" } else { ", loading more" };
            let page_note = if pages > 1 {
                format!(", page {} of {pages}", page_index + 1)
            } else {
                String::new()
            };
            rsx! {
                div { class: "pager",
                    span { class: "muted",
                        "{shown.len()} of {list.users.len()} users{loading_note}{page_note}"
                    }
                    if pages > 1 {
                        button {
                            class: "secondary",
                            disabled: page_index == 0,
                            onclick: move |_| page.set(page_index - 1),
                            "Previous"
                        }
                        button {
                            class: "secondary",
                            disabled: page_index + 1 == pages,
                            onclick: move |_| page.set(page_index + 1),
                            "Next"
                        }
                    }
                }
                table {
                    thead {
                        tr {
                            SortHeader { label: "ID", column: SortColumn::Id, sort, page }
                            SortHeader { label: "Username", column: SortColumn::Username, sort, page }
                            SortHeader { label: "Status", column: SortColumn::Status, sort, page }
                            SortHeader { label: "Created", column: SortColumn::Created, sort, page }
                            th {}
                        }
                    }
                    tbody {
                        for user in rows {
                            tr { key: "{user.id}",
                                td { "{user.id}" }
                                td {
                                    "{user.username}"
                                    if user.id == ROOT_USER_ID {
                                        span { class: "badge", "root" }
                                    }
                                }
                                td {
                                    span {
                                        class: if user.status == UserStatus::Active { "badge active" } else { "badge" },
                                        "{user.status.as_str()}"
                                    }
                                }
                                td { {format::timestamp(user.created_at)} }
                                td { class: "num",
                                    button {
                                        class: "secondary small",
                                        onclick: {
                                            let user_id = user.id;
                                            move |_| dialog.set(Some(UserDialog::Edit(user_id)))
                                        },
                                        "Edit"
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    };
    let edited = match dialog() {
        Some(UserDialog::Edit(user_id)) => list
            .users
            .binary_search_by_key(&user_id, |user| user.id)
            .ok()
            .map(|index| list.users[index].clone()),
        _ => None,
    };

    rsx! {
        // Inert under a dialog, so the keyboard cannot reach Edit or New user
        // and replace the open form while its request runs.
        div { inert: if dialog().is_some() { "true" },
            PageHeader {
                title: "Users",
                actions: rsx! {
                    input {
                        class: "search",
                        r#type: "search",
                        aria_label: "Search users",
                        placeholder: "Search",
                        value: search,
                        oninput: move |event| {
                            search.set(event.value());
                            page.set(0);
                        },
                    }
                    button { onclick: move |_| dialog.set(Some(UserDialog::New)), "New user" }
                },
            }
            {body}
        }
        match (dialog(), edited) {
            (Some(UserDialog::New), _) => rsx! {
                NewUserForm { on_close: close, on_created: saved }
            },
            (Some(UserDialog::Edit(_)), Some(user)) => rsx! {
                EditUserForm { user, on_close: close, on_saved: saved }
            },
            _ => rsx! {},
        }
    }
}

#[component]
fn SortHeader(
    label: &'static str,
    column: SortColumn,
    sort: Signal<Sort>,
    page: Signal<usize>,
) -> Element {
    let current = sort();
    let mark = match (current.column == column, current.descending) {
        (false, _) => "",
        (true, false) => "\u{25B2}",
        (true, true) => "\u{25BC}",
    };
    rsx! {
        th { aria_sort: current.aria(column),
            button {
                class: "sort",
                r#type: "button",
                onclick: move |_| {
                    sort.with_mut(|sort| *sort = sort.clicked(column));
                    page.set(0);
                },
                "{label}"
                span { class: "sort-mark", aria_hidden: "true", "{mark}" }
            }
        }
    }
}

/// The indexes of the users whose name holds `query`, in `sort` order.
/// `query` is already lowercase, so the search ignores case.
fn visible_users(users: &[UserInfo], query: &str, sort: Sort) -> Vec<usize> {
    let mut shown: Vec<usize> = users
        .iter()
        .enumerate()
        .filter(|(_, user)| query.is_empty() || user.username.to_lowercase().contains(query))
        .map(|(index, _)| index)
        .collect();
    shown.sort_by(|&left, &right| sort.compare(&users[left], &users[right]));
    shown
}

#[cfg(test)]
mod tests {
    use super::*;

    fn user(id: u32, username: &str, status: UserStatus, created_at: u64) -> UserInfo {
        UserInfo {
            id,
            created_at,
            status,
            username: username.to_owned(),
        }
    }

    fn sample() -> Vec<UserInfo> {
        vec![
            user(0, "iggy", UserStatus::Active, 30),
            user(1, "Bob", UserStatus::Inactive, 10),
            user(2, "alice", UserStatus::Active, 20),
            user(3, "carol", UserStatus::Inactive, 20),
        ]
    }

    fn ids(users: &[UserInfo], shown: &[usize]) -> Vec<u32> {
        shown.iter().map(|&index| users[index].id).collect()
    }

    #[test]
    fn given_mixed_case_query_should_match_names_ignoring_case() {
        let users = sample();
        let shown = visible_users(&users, "bo", Sort::default());
        assert_eq!(ids(&users, &shown), [1]);
        assert_eq!(visible_users(&users, "", Sort::default()).len(), 4);
    }

    #[test]
    fn given_each_column_should_sort_both_ways_with_id_ties() {
        let users = sample();
        let cases = [
            (SortColumn::Id, [0, 1, 2, 3]),
            (SortColumn::Username, [2, 1, 3, 0]),
            (SortColumn::Status, [0, 2, 1, 3]),
            (SortColumn::Created, [1, 2, 3, 0]),
        ];
        for (column, ascending) in cases {
            let sort = Sort {
                column,
                descending: false,
            };
            assert_eq!(
                ids(&users, &visible_users(&users, "", sort)),
                ascending,
                "{column:?}"
            );
            let descending: Vec<u32> = ascending.into_iter().rev().collect();
            let reversed = visible_users(&users, "", sort.clicked(column));
            assert_eq!(ids(&users, &reversed), descending, "{column:?}");
        }
    }

    #[test]
    fn given_click_on_another_column_should_sort_it_ascending() {
        let by_name_descending = Sort::default()
            .clicked(SortColumn::Username)
            .clicked(SortColumn::Username);
        assert!(by_name_descending.descending);
        assert_eq!(
            by_name_descending.clicked(SortColumn::Created),
            Sort {
                column: SortColumn::Created,
                descending: false,
            }
        );
    }
}
