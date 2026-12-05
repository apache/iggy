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

//! The bridge beside an Iggy server that has its shared memory link on.
//!
//! A move to the link sets the umask of the whole process for a moment, and a directory that a
//! test creates in that moment cannot be entered. So these tests have a binary of their own and
//! run one at a time.

#![cfg(target_os = "linux")]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use serial_test::serial;
use tokio::time::{Instant, sleep};
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};

use iggy_gateway_kafka::bridge::IggyBridge;

#[path = "common/iggy_server.rs"]
mod iggy_server;

use iggy_server::TestServer;

const SERVER_LINK_ON: (&str, &str) = ("IGGY_IPC_ENABLED", "true");
/// The SDK crate is `iggy`, so each of its modules logs under this prefix.
const SDK_TARGET: &str = "iggy::";
/// What the SDK logs once a connection to the only node serves its session over the link.
const MOVED: &str = "The shared memory link to replica 0 is ready.";
/// In every SDK line about the link, also in a line about an attempt that stays on TCP.
const LINK: &str = "shared memory";
/// The longest wait for the move. It covers one attempt with its own limits: 2 s for the answer
/// of the server to the handshake and 10 s for the bind of the session. A failed attempt tries
/// again only after 30 s.
const MOVE_TIMEOUT: Duration = Duration::from_secs(20);
const POLL_INTERVAL: Duration = Duration::from_millis(10);
/// How long a bridge with the link off must log nothing about the link. With the link on, the
/// move comes about 40 ms after the connect starts.
const NO_MOVE_WINDOW: Duration = Duration::from_secs(2);
const TOPIC: &str = "ipc-link";

#[tokio::test]
#[serial]
async fn given_a_server_with_the_link_when_the_bridge_connects_should_move_to_it() {
    let log = SdkLog::default();
    let _capture =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(log.clone()));
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn_with_env(data_dir.path(), &[SERVER_LINK_ON]).await;

    let bridge = IggyBridge::connect(server.test_config())
        .await
        .expect("the bridge connects to a ready server");

    assert!(
        log.shows_within(MOVED, MOVE_TIMEOUT).await,
        "the bridge did not move to the link within {MOVE_TIMEOUT:?}: {:?}",
        log.messages()
    );
    bridge
        .ensure_stream_and_topic(TOPIC, 1)
        .await
        .expect("a call over the link");
    bridge.close().await.expect("the bridge closes");
}

#[tokio::test]
#[serial]
async fn given_the_link_off_in_the_config_when_the_bridge_connects_should_stay_on_tcp() {
    let log = SdkLog::default();
    let _capture =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(log.clone()));
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn_with_env(data_dir.path(), &[SERVER_LINK_ON]).await;
    let mut config = server.test_config();
    config.ipc = false;
    let address = config.address.clone();

    let bridge = IggyBridge::connect(config)
        .await
        .expect("the bridge connects to a ready server");
    bridge
        .ensure_stream_and_topic(TOPIC, 1)
        .await
        .expect("a call over TCP");
    sleep(NO_MOVE_WINDOW).await;

    let messages = log.messages();
    assert!(
        messages.iter().any(|message| message.contains(&address)),
        "the capture saw no SDK line of the TCP connect to {address}: {messages:?}"
    );
    assert!(
        !messages.iter().any(|message| message.contains(LINK)),
        "the bridge used the link while it is off: {messages:?}"
    );
    bridge.close().await.expect("the bridge closes");
}

/// The messages of the SDK's log lines while it is the default subscriber of the test's thread.
/// The test's runtime runs every task of the bridge on that thread.
#[derive(Clone, Default)]
struct SdkLog(Arc<Mutex<Vec<String>>>);

impl SdkLog {
    fn messages(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }

    fn shows(&self, text: &str) -> bool {
        self.0
            .lock()
            .unwrap()
            .iter()
            .any(|message| message.contains(text))
    }

    async fn shows_within(&self, text: &str, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        while !self.shows(text) && Instant::now() < deadline {
            sleep(POLL_INTERVAL).await;
        }
        self.shows(text)
    }
}

impl<S: Subscriber> Layer<S> for SdkLog {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        if event.metadata().target().starts_with(SDK_TARGET) {
            let mut message = Message::default();
            event.record(&mut message);
            self.0.lock().unwrap().push(message.0);
        }
    }
}

#[derive(Default)]
struct Message(String);

impl Visit for Message {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}
