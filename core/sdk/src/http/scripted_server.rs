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

//! A scripted HTTP/1.1 peer for the HTTP client tests. It answers each request with the next
//! scripted reply on its own connection and records what the client sent.

use crate::http::http_client::HttpClient;
use crate::prelude::{
    HttpClientConfig, IggyByteSize, IggyError, IggyTimestamp, Partition, PartitionContext,
    PolledMessages, StreamDetails, Topic, TopicDetails,
};
use reqwest::Url;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
#[cfg(target_os = "macos")]
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
#[cfg(not(target_os = "macos"))]
use tokio::net::TcpListener;
#[cfg(target_os = "macos")]
use tokio::net::UnixListener;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::Instant;

/// The answer past the end of the script. The retry middleware never resends a 4xx, so the
/// client fails at once and the test sees the extra request.
const UNSCRIPTED_STATUS: u16 = 418;
const HEAD_END: &[u8] = b"\r\n\r\n";
const STREAM_ID: u32 = 1;
const TOPIC_ID: u32 = 1;
/// Resolves the target of a request line, which holds only a path and a query.
const REQUEST_ORIGIN: &str = "http://localhost";
#[cfg(target_os = "macos")]
const SOCKET_NAME: &str = "http.sock";

/// One request the client sent.
#[derive(Debug)]
pub struct Recorded {
    /// For example `POST /streams/1/topics/1/messages HTTP/1.1`.
    pub line: String,
    pub(super) body: Vec<u8>,
    /// Time since the server started, on the clock of the test runtime.
    pub(super) at: Duration,
}

impl Recorded {
    /// The `context` the request body carries, `None` when the field is absent or null.
    pub(super) fn context(&self) -> Option<PartitionContext> {
        let body: serde_json::Value = serde_json::from_slice(&self.body).unwrap();
        body.get("context")
            .and_then(|context| serde_json::from_value(context.clone()).unwrap())
    }

    /// The value of `key` in the query of the request, `None` when the key is absent.
    pub(super) fn query(&self, key: &str) -> Option<String> {
        let target = self.line.split_whitespace().nth(1).unwrap();
        Url::parse(&format!("{REQUEST_ORIGIN}{target}"))
            .unwrap()
            .query_pairs()
            .find(|(name, _)| name == key)
            .map(|(_, value)| value.into_owned())
    }
}

pub struct Reply {
    /// `None` closes the connection without an answer.
    status: Option<u16>,
    body: String,
    /// Closes the connection after the head, so the body it announces never arrives.
    cut: bool,
    /// Keeps the connection open instead of closing it, without a status or after a cut head.
    stall: bool,
}

impl Reply {
    pub(super) fn empty(status: u16) -> Self {
        Self {
            status: Some(status),
            body: String::new(),
            cut: false,
            stall: false,
        }
    }

    /// A body that is not the server's, as a proxy in front of it renders.
    pub(crate) fn text(status: u16, body: &str) -> Self {
        Self {
            body: body.to_owned(),
            ..Self::empty(status)
        }
    }

    /// A server that fails after it read the request.
    pub(super) fn hang_up() -> Self {
        Self {
            status: None,
            body: String::new(),
            cut: false,
            stall: false,
        }
    }

    /// A server that never answers the request it read.
    pub fn stall() -> Self {
        Self {
            stall: true,
            ..Self::hang_up()
        }
    }

    /// The error body the server renders for `error`.
    pub fn error(status: u16, error: &IggyError) -> Self {
        Self {
            status: Some(status),
            body: serde_json::json!({
                "id": error.as_code(),
                "code": error.as_string(),
                "reason": error.to_string(),
                "field": null,
            })
            .to_string(),
            cut: false,
            stall: false,
        }
    }

    pub fn topic(contexts: &[(u32, PartitionContext)]) -> Self {
        Self {
            status: Some(200),
            body: topic_details_json(contexts),
            cut: false,
            stall: false,
        }
    }

    /// The answer to a poll that found no messages.
    pub(super) fn polled() -> Self {
        Self::batch(&PolledMessages::empty())
    }

    /// The answer to a poll that found `batch`.
    pub(super) fn batch(batch: &PolledMessages) -> Self {
        Self {
            status: Some(200),
            body: serde_json::to_string(batch).unwrap(),
            cut: false,
            stall: false,
        }
    }

    /// This answer with its body lost after the head.
    pub(super) fn cut(self) -> Self {
        Self { cut: true, ..self }
    }

    /// This answer with its body held back after the head, so the client waits for it.
    pub(crate) fn stalled_body(self) -> Self {
        Self {
            cut: true,
            stall: true,
            ..self
        }
    }

    pub(super) fn stream() -> Self {
        Self::stream_of(&[])
    }

    /// A stream whose topics are `names`, with their positions as ids.
    pub fn stream_of(names: &[String]) -> Self {
        let topics: Vec<_> = (0..)
            .zip(names)
            .map(|(id, name)| Topic {
                id,
                created_at: IggyTimestamp::zero(),
                name: name.clone(),
                size: IggyByteSize::default(),
                messages_count: 0,
                partitions_count: 1,
                options: BTreeMap::default(),
            })
            .collect();
        let stream = StreamDetails {
            id: STREAM_ID,
            created_at: IggyTimestamp::zero(),
            name: "stream".to_owned(),
            size: IggyByteSize::default(),
            messages_count: 0,
            topics_count: u32::try_from(topics.len()).unwrap(),
            topics,
            options: BTreeMap::default(),
        };
        Self {
            status: Some(200),
            body: serde_json::to_string(&stream).unwrap(),
            cut: false,
            stall: false,
        }
    }
}

pub struct ScriptedServer {
    api_url: String,
    #[cfg(target_os = "macos")]
    directory: TempDir,
    requests: Arc<Mutex<Vec<Recorded>>>,
    arrived: Arc<Notify>,
    task: JoinHandle<()>,
}

impl ScriptedServer {
    pub async fn start(replies: Vec<Reply>) -> Self {
        // On macOS a loopback TCP connect can still be pending when Tokio advances the paused clock to the request deadline.
        #[cfg(target_os = "macos")]
        let (listener, api_url, directory) = {
            let directory = tokio::task::spawn_blocking(tempfile::tempdir)
                .await
                .unwrap()
                .unwrap();
            let listener = UnixListener::bind(directory.path().join(SOCKET_NAME)).unwrap();
            (listener, REQUEST_ORIGIN.to_owned(), directory)
        };
        #[cfg(not(target_os = "macos"))]
        let (listener, api_url) = {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let api_url = format!("http://{}", listener.local_addr().unwrap());
            (listener, api_url)
        };
        let requests = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&requests);
        let arrived = Arc::new(Notify::new());
        let notify = Arc::clone(&arrived);
        let started = Instant::now();
        let task = tokio::spawn(async move {
            let mut replies = replies.into_iter();
            #[expect(
                clippy::collection_is_never_read,
                reason = "the vector keeps each stalled connection open, so its client waits for a reply that never comes"
            )]
            let mut stalled = Vec::new();
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let (line, body) = read_request(&mut stream).await;
                recorded.lock().unwrap().push(Recorded {
                    line,
                    body,
                    at: started.elapsed(),
                });
                notify.notify_one();
                let reply = replies
                    .next()
                    .unwrap_or_else(|| Reply::empty(UNSCRIPTED_STATUS));
                let Some(status) = reply.status else {
                    if reply.stall {
                        stalled.push(stream);
                    }
                    continue;
                };
                let head = format!(
                    "HTTP/1.1 {} Scripted\r\ncontent-type: application/json\r\n\
                     content-length: {}\r\nconnection: close\r\n\r\n",
                    status,
                    reply.body.len(),
                );
                stream.write_all(head.as_bytes()).await.unwrap();
                if !reply.cut {
                    stream.write_all(reply.body.as_bytes()).await.unwrap();
                } else if reply.stall {
                    stalled.push(stream);
                }
            }
        });
        Self {
            api_url,
            #[cfg(target_os = "macos")]
            directory,
            requests,
            arrived,
            task,
        }
    }

    /// Waits until the server read a request, or returns at once if it read one since the last
    /// wait.
    pub async fn request_arrived(&self) {
        self.arrived.notified().await;
    }

    /// A client logged in with a token, so every path passes the authentication check.
    pub fn client(&self) -> HttpClient {
        let client = HttpClient::create(Arc::new(HttpClientConfig {
            api_url: self.api_url.clone(),
            jwt: Some("token".to_owned()),
            ..Default::default()
        }))
        .unwrap();
        #[cfg(target_os = "macos")]
        let client = client
            .with_unix_socket(self.directory.path().join(SOCKET_NAME))
            .unwrap();
        client
    }

    /// Takes the requests recorded so far.
    pub fn requests(&self) -> Vec<Recorded> {
        std::mem::take(&mut *self.requests.lock().unwrap())
    }
}

impl Drop for ScriptedServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Topic details whose partitions carry `contexts`, keyed by partition id.
pub fn topic_details_json(contexts: &[(u32, PartitionContext)]) -> String {
    let partitions = contexts
        .iter()
        .map(|&(id, context)| Partition {
            id,
            created_at: IggyTimestamp::zero(),
            segments_count: 1,
            current_offset: 0,
            size: IggyByteSize::default(),
            messages_count: 0,
            context,
            members: Vec::new(),
            in_sync_members: Vec::new(),
        })
        .collect::<Vec<_>>();
    serde_json::to_string(&TopicDetails {
        id: TOPIC_ID,
        created_at: IggyTimestamp::zero(),
        name: "topic".to_owned(),
        size: IggyByteSize::default(),
        messages_count: 0,
        partitions_count: u32::try_from(partitions.len()).unwrap(),
        partitions,
        options: BTreeMap::default(),
    })
    .unwrap()
}

/// Reads one request whose body, if any, has a `content-length`.
async fn read_request(stream: &mut (impl AsyncReadExt + Unpin)) -> (String, Vec<u8>) {
    let mut request = Vec::new();
    let mut chunk = [0u8; 1024];
    loop {
        let read = stream.read(&mut chunk).await.unwrap();
        assert_ne!(read, 0, "the client closed the connection mid-request");
        request.extend_from_slice(&chunk[..read]);
        let Some(head_len) = request
            .windows(HEAD_END.len())
            .position(|window| window == HEAD_END)
        else {
            continue;
        };
        let head = String::from_utf8_lossy(&request[..head_len]).into_owned();
        let body_len = head
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
            .map_or(0, |(_, value)| value.trim().parse::<usize>().unwrap());
        let body_start = head_len + HEAD_END.len();
        if request.len() >= body_start + body_len {
            let line = head.lines().next().unwrap_or_default().to_owned();
            return (line, request[body_start..body_start + body_len].to_vec());
        }
    }
}
