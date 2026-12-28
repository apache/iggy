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

//! Browser events that no element of the page receives.

use dioxus::prelude::*;
use web_sys::EventTarget;
use web_sys::wasm_bindgen::JsCast;
use web_sys::wasm_bindgen::closure::Closure;

const LIGHT_THEME_QUERY: &str = "(prefers-color-scheme: light)";

/// Removes its listener when dropped.
struct Listener {
    target: EventTarget,
    event: &'static str,
    callback: Closure<dyn FnMut()>,
}

impl Listener {
    /// `None` where the browser refuses it. The page then misses the event.
    fn new(
        target: EventTarget,
        event: &'static str,
        callback: impl FnMut() + 'static,
    ) -> Option<Self> {
        let callback = Closure::<dyn FnMut()>::new(callback);
        target
            .add_event_listener_with_callback(event, callback.as_ref().unchecked_ref())
            .ok()?;
        Some(Self {
            target,
            event,
            callback,
        })
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        // The callback goes with the listener, so there is nothing left to do
        // about a failure.
        let _: Option<()> = self
            .target
            .remove_event_listener_with_callback(self.event, self.callback.as_ref().unchecked_ref())
            .ok();
    }
}

/// Runs `on_show` each time the browser shows this tab again.
pub fn use_page_shown(mut on_show: impl FnMut() + 'static) {
    let _listener = use_hook(|| {
        let shown = move || {
            if page_is_visible() {
                on_show();
            }
        };
        let document = web_sys::window().and_then(|window| window.document());
        std::rc::Rc::new(
            document.and_then(|document| Listener::new(document.into(), "visibilitychange", shown)),
        )
    });
}

pub fn page_is_visible() -> bool {
    web_sys::window()
        .and_then(|window| window.document())
        .is_none_or(|document| !document.hidden())
}

/// Changes when the operating system switches between light and dark.
pub fn use_system_theme() -> Signal<u32> {
    let mut changes = use_signal(|| 0);
    let _listener = use_hook(|| {
        let query = web_sys::window()
            .and_then(|window| window.match_media(LIGHT_THEME_QUERY).ok().flatten());
        std::rc::Rc::new(
            query.and_then(|query| Listener::new(query.into(), "change", move || changes += 1)),
        )
    });
    changes
}
