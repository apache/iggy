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

//! Records the tracing events a test triggers, as an operator's log shows them.
//!
//! One global subscriber serves every test of the binary, and a thread keeps
//! only the events it logs while it captures. A subscriber set as the default
//! of the test's thread would miss events when tests run as threads of one
//! process: tracing caches for the whole process whether a callsite is
//! enabled, and while one subscriber exists it asks the default of the thread
//! that reaches the callsite first. A thread without a capture then disables
//! the callsite for the capturing thread too.

use std::cell::RefCell;
use std::fmt;
use std::sync::Once;
use std::sync::atomic::{AtomicBool, Ordering};
use tracing::field::{Field, Visit};
use tracing::level_filters::LevelFilter;
use tracing::{Event, Level, Metadata, Subscriber, span};

/// One event as a log line shows it. Fields are sorted by name, so the
/// emitter may reorder them, but a field logged twice still shows.
#[derive(Debug, PartialEq, Eq)]
pub struct LoggedEvent {
    /// Target of the event: the module path of its callsite, unless the macro names one.
    pub target: &'static str,
    /// Level that the event was logged at.
    pub level: Level,
    /// `(name, value)` pairs sorted by name, `message` included. A string value is kept as
    /// it is, any other value as its `Debug` text.
    pub fields: Vec<(&'static str, String)>,
}

impl LoggedEvent {
    /// The value of the field `name`, as the log line shows it. The text
    /// after the fields is the field `message`.
    #[must_use]
    pub fn field(&self, name: &str) -> Option<&str> {
        self.fields
            .iter()
            .find(|(field, _)| *field == name)
            .map(|(_, value)| value.as_str())
    }
}

/// Runs `emit` and returns the events it logged on this thread, in order.
pub fn logged_events(emit: impl FnOnce()) -> Vec<LoggedEvent> {
    let capture = Capture::start();
    emit();
    capture.finish()
}

/// Awaits `emit` and returns its output with the events this thread logged
/// meanwhile, in order.
///
/// Unlike a capture of `emit` alone, this also records
/// the tasks that the thread's runtime runs while `emit` waits, such as a
/// spawned checkpoint job or a detached shutdown watchdog.
pub async fn logged_events_while<F: Future>(emit: F) -> (F::Output, Vec<LoggedEvent>) {
    let capture = Capture::start();
    let output = emit.await;
    (output, capture.finish())
}

thread_local! {
    /// The events of this thread's capture, `None` while it has none.
    static CAPTURED: RefCell<Option<Vec<LoggedEvent>>> = const { RefCell::new(None) };
}

static INSTALL: Once = Once::new();
static INSTALLED: AtomicBool = AtomicBool::new(false);

/// The capture of this thread. Dropping it, also when the test panics,
/// restores the capture it replaced.
struct Capture {
    replaced: Option<Vec<LoggedEvent>>,
}

impl Capture {
    fn start() -> Self {
        INSTALL.call_once(install);
        Self {
            replaced: CAPTURED.replace(Some(Vec::new())),
        }
    }

    fn finish(self) -> Vec<LoggedEvent> {
        let events = CAPTURED.take().unwrap_or_default();
        drop(self);
        events
    }
}

impl Drop for Capture {
    fn drop(&mut self) {
        CAPTURED.set(self.replaced.take());
    }
}

#[expect(
    clippy::expect_used,
    reason = "`INSTALL` runs this once, and no other code of a test binary sets a global subscriber"
)]
fn install() {
    tracing::subscriber::set_global_default(EventLog)
        .expect("no other code of the test binary sets a global subscriber");
    INSTALLED.store(true, Ordering::Release);
    tracing::callsite::rebuild_interest_cache();
}

struct EventLog;

impl Subscriber for EventLog {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    // No callsite may be reached before `set_global_default` returns: the
    // thread reaching it would find no subscriber and cache it as disabled.
    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(if INSTALLED.load(Ordering::Acquire) {
            LevelFilter::TRACE
        } else {
            LevelFilter::OFF
        })
    }

    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }

    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}

    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}

    fn event(&self, event: &Event<'_>) {
        // `try_with`, because a thread can log while its thread locals are
        // destroyed, and a panic there aborts the process.
        let capturing = CAPTURED
            .try_with(|captured| captured.borrow().is_some())
            .unwrap_or(false);
        if !capturing {
            return;
        }
        let logged = LoggedEvent::from(event);
        CAPTURED.with_borrow_mut(|captured| {
            if let Some(events) = captured {
                events.push(logged);
            }
        });
    }

    fn enter(&self, _: &span::Id) {}

    fn exit(&self, _: &span::Id) {}
}

impl From<&Event<'_>> for LoggedEvent {
    fn from(event: &Event<'_>) -> Self {
        let mut fields = FieldText::default();
        event.record(&mut fields);
        fields.0.sort_unstable();
        let metadata = event.metadata();
        Self {
            target: metadata.target(),
            level: *metadata.level(),
            fields: fields.0,
        }
    }
}

#[derive(Default)]
struct FieldText(Vec<(&'static str, String)>);

impl Visit for FieldText {
    // Without this, string values arrive through `record_debug` in quotes.
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.push((field.name(), value.to_owned()));
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.0.push((field.name(), format!("{value:?}")));
    }
}
