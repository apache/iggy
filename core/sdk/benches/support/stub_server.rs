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

//! A server that knows one topic and stores nothing: it answers what a producer asks for and
//! counts what it receives. It runs on a thread of its own, so a benchmark does not share its
//! runtime with it.

use bytes::{Bytes, BytesMut};
use iggy::prelude::{Client, IggyClient, SendMessagesConfirmationResponse};
use iggy_binary_protocol::batch::decode_batch_slice;
use iggy_binary_protocol::codes::{
    BIND_SESSION_CODE, GET_CLUSTER_METADATA_CODE, GET_PARTITION_EPOCH_ROUTE_CODE, GET_STREAM_CODE,
    GET_TOPIC_CODE, LOGIN_REGISTER_CODE, SEND_MESSAGES_CODE,
};
use iggy_binary_protocol::consensus::HEADER_SIZE;
use iggy_binary_protocol::requests::messages::SendMessagesHeader;
use iggy_binary_protocol::responses::messages::{
    PartitionEpochRouteResponse, SendMessagesResponse,
};
use iggy_binary_protocol::responses::streams::{GetStreamResponse, StreamResponse, TopicResponse};
use iggy_binary_protocol::responses::system::{ClusterMetadataResponse, ClusterNodeResponse};
use iggy_binary_protocol::responses::topics::{GetTopicResponse, PartitionResponse};
use iggy_binary_protocol::responses::users::LoginRegisterResponse;
use iggy_binary_protocol::{
    Command, IGGY_PROTOCOL_VERSION, Operation, PartitionContext, PrepareHeader, ReplyHeader,
    RequestHeader, WireDecode, WireEncode, WireName, WireOptions, WirePartitioning,
};
use iggy_common::{ClusterNodeRole, ClusterNodeStatus};
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Builder;
use tokio::sync::Notify;

pub const STREAM: &str = "stream";
pub const TOPIC: &str = "topic";
const SESSION: u64 = 1;
/// Small enough that the body of a large write skips the buffer, which saves a copy.
const READ_BUFFER: usize = 64 * 1024;

/// What the server received since the last [`StubServer::expect`].
#[derive(Default)]
pub struct Received {
    /// The messages of each partition.
    pub messages: Vec<u64>,
    /// The number of messages in each write, in the order the writes arrived.
    pub write_sizes: Vec<u32>,
    /// The time that the replies to all writes were held back, added up although it overlaps.
    pub reply_delay: Duration,
    /// The requests for the topic or for a partition route.
    pub lookups: u64,
    /// The message ids of each partition in the order they arrived, if the server keeps them.
    pub ids: Option<Vec<Vec<u128>>>,
    /// The expected messages that did not arrive yet.
    remaining: u64,
}

struct State {
    partitions: u32,
    reply_delay: Duration,
    address: SocketAddr,
    received: Mutex<Received>,
    complete: Notify,
    stop: Notify,
}

/// Dropping it stops the server and waits for its thread, so that the next case starts without it.
pub struct StubServer {
    state: Arc<State>,
    thread: Option<thread::JoinHandle<()>>,
}

impl StubServer {
    /// Serves a topic of `partitions` partitions on a free local port until it is dropped.
    /// Each write gets its reply after `reply_delay`, however many others wait for theirs.
    #[expect(
        clippy::expect_used,
        reason = "a benchmark cannot go on without its server"
    )]
    pub fn start(partitions: u32, reply_delay: Duration) -> Self {
        let listener =
            std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("a free local port");
        listener
            .set_nonblocking(true)
            .expect("a non-blocking listener");
        let state = Arc::new(State {
            partitions,
            reply_delay,
            address: listener.local_addr().expect("a bound listener"),
            received: Mutex::new(Received {
                messages: vec![0; partitions as usize],
                ..Received::default()
            }),
            complete: Notify::new(),
            stop: Notify::new(),
        });
        let served = Arc::clone(&state);
        let thread = thread::spawn(move || {
            let runtime = Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a runtime");
            runtime.block_on(async {
                let listener = TcpListener::from_std(listener).expect("a listener");
                loop {
                    let accepted = tokio::select! {
                        accepted = listener.accept() => accepted,
                        () = served.stop.notified() => return,
                    };
                    let (stream, _) = accepted.expect("an accepted connection");
                    stream.set_nodelay(true).expect("a connected socket");
                    let _: tokio::task::JoinHandle<()> =
                        tokio::spawn(Arc::clone(&served).serve(stream));
                }
            });
        });
        Self {
            state,
            thread: Some(thread),
        }
    }

    pub(super) fn partitions(&self) -> u32 {
        self.state.partitions
    }

    /// A client that signed in.
    #[expect(clippy::expect_used, reason = "the server accepts every sign-in")]
    pub(super) async fn connect(&self) -> IggyClient {
        let address = self.state.address;
        let client =
            IggyClient::from_connection_string(&format!("iggy://iggy:iggy@{address}?nodelay=true"))
                .expect("a valid connection string");
        Client::connect(&client).await.expect("a connection");
        client
    }

    /// Forgets what it received, and waits for `messages` from now on.
    pub fn expect(&self, messages: usize, keeps_ids: bool) {
        let partitions = self.state.partitions as usize;
        *self.state.received() = Received {
            messages: vec![0; partitions],
            // Reserved here, because growing it would add to the time of the producer.
            write_sizes: Vec::with_capacity(messages),
            ids: keeps_ids.then(|| vec![Vec::new(); partitions]),
            remaining: messages as u64,
            ..Received::default()
        };
    }

    /// Waits until the expected messages arrived.
    pub async fn complete(&self) {
        self.state.complete.notified().await;
    }

    pub fn take_received(&self) -> Received {
        std::mem::take(&mut *self.state.received())
    }
}

impl Drop for StubServer {
    fn drop(&mut self) {
        self.state.stop.notify_one();
        if let Some(thread) = self.thread.take() {
            // A panic of the server already failed the case.
            let _: Option<()> = thread.join().ok();
        }
    }
}

impl State {
    fn received(&self) -> MutexGuard<'_, Received> {
        self.received.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[expect(
        clippy::expect_used,
        reason = "the client sends whole frames with valid headers"
    )]
    async fn serve(self: Arc<Self>, stream: TcpStream) {
        let (reader, mut writer) = stream.into_split();
        let mut reader = BufReader::with_capacity(READ_BUFFER, reader);
        let (replies, ready) = flume::unbounded::<BytesMut>();
        let _: tokio::task::JoinHandle<()> = tokio::spawn(async move {
            while let Ok(reply) = ready.recv_async().await {
                if writer.write_all(&reply).await.is_err() {
                    return;
                }
            }
        });
        let mut header = [0; HEADER_SIZE];
        // Kept between writes, because a new one for each would add to the time of the producer.
        let mut buffer = Vec::new();
        while reader.read_exact(&mut header).await.is_ok() {
            let request: RequestHeader =
                bytemuck::checked::try_pod_read_unaligned(&header).expect("a request header");
            let size = request.size as usize - HEADER_SIZE;
            if buffer.len() < size {
                buffer.resize(size, 0);
            }
            let body = &mut buffer[..size];
            if reader.read_exact(body).await.is_err() {
                return;
            }
            let code = code_of(&request);
            let (reply, delay) = if code == SEND_MESSAGES_CODE {
                (self.write(&request, body), self.reply_delay)
            } else {
                (answer(&request, &self.look_up(code)), Duration::ZERO)
            };
            if !delay.is_zero() {
                let state = Arc::clone(&self);
                let replies = replies.clone();
                // Created here, so the delay does not start only when the task first runs.
                let started = Instant::now();
                let delayed = tokio::time::sleep(delay);
                let _: tokio::task::JoinHandle<()> = tokio::spawn(async move {
                    delayed.await;
                    // Before the reply, after which the round can end.
                    state.received().reply_delay += started.elapsed();
                    // The client can be gone by now.
                    let _: Option<()> = replies.send(reply).ok();
                });
            } else if replies.send(reply).is_err() {
                return;
            }
        }
    }

    /// Counts a write, and confirms it at the next offset of its partition.
    #[expect(
        clippy::expect_used,
        clippy::panic,
        reason = "the client sends valid batches and picks the partition of each"
    )]
    fn write(&self, request: &RequestHeader, body: &[u8]) -> BytesMut {
        let (length, rest) = body.split_first_chunk().expect("a metadata length");
        let (metadata, batch) = rest.split_at(u32::from_le_bytes(*length) as usize);
        let metadata = SendMessagesHeader::decode_from(metadata).expect("a metadata section");
        let WirePartitioning::PartitionId(partition_id) = metadata.partitioning else {
            panic!("the client picks the partition: {metadata:?}");
        };
        let mut received = self.received();
        let count = received
            .messages
            .get_mut(partition_id as usize)
            .expect("a partition of the topic");
        let base_offset = *count;
        *count += u64::from(metadata.messages_count);
        if let Some(ids) = &mut received.ids {
            let batch = decode_batch_slice(batch).expect("a valid batch");
            ids[partition_id as usize].extend(batch.iter().map(|message| message.header.id));
        }
        received.write_sizes.push(metadata.messages_count);
        // Nothing remains for the writes of the setup, which must not complete the first round.
        // A write that arrives twice can exceed what remains. The counts per partition show it.
        if received.remaining > 0 {
            received.remaining = received
                .remaining
                .saturating_sub(u64::from(metadata.messages_count));
            if received.remaining == 0 {
                self.complete.notify_one();
            }
        }
        drop(received);
        let confirmation = SendMessagesResponse {
            confirmations: vec![SendMessagesConfirmationResponse {
                stream_id: 1,
                topic_id: 1,
                partition_id,
                base_offset,
            }],
        };
        committed(request, base_offset + 1, &confirmation)
    }

    #[expect(clippy::expect_used, reason = "the names are short")]
    fn look_up(&self, code: u32) -> Bytes {
        let name = |name: &str| WireName::new(name).expect("a valid name");
        match code {
            LOGIN_REGISTER_CODE | BIND_SESSION_CODE => LoginRegisterResponse {
                user_id: 1,
                session: SESSION,
                server_protocol_version: IGGY_PROTOCOL_VERSION,
                server_version: name("stub"),
            }
            .to_bytes(),
            GET_CLUSTER_METADATA_CODE => ClusterMetadataResponse {
                name: "stub".to_owned(),
                nodes: vec![ClusterNodeResponse {
                    replica_id: 0,
                    name: "stub".to_owned(),
                    ip: self.address.ip().to_string(),
                    tcp_port: self.address.port(),
                    quic_port: 0,
                    http_port: 0,
                    websocket_port: 0,
                    role: ClusterNodeRole::Leader as u8,
                    status: ClusterNodeStatus::Healthy as u8,
                }],
            }
            .to_bytes(),
            GET_PARTITION_EPOCH_ROUTE_CODE => {
                self.received().lookups += 1;
                PartitionEpochRouteResponse {
                    incarnation: 1,
                    configuration_epoch: 0,
                    metadata_op: 1,
                    view: 0,
                    partitions_count: self.partitions,
                    primary_replica: 0,
                }
                .to_bytes()
            }
            GET_STREAM_CODE => GetStreamResponse {
                stream: StreamResponse {
                    id: 1,
                    created_at: 0,
                    topics_count: 1,
                    size_bytes: 0,
                    messages_count: 0,
                    name: name(STREAM),
                    options: WireOptions::empty(),
                    derived_options: WireOptions::empty(),
                },
                topics: vec![self.topic(name(TOPIC))],
            }
            .to_bytes(),
            GET_TOPIC_CODE => {
                self.received().lookups += 1;
                GetTopicResponse {
                    topic: self.topic(name(TOPIC)),
                    partitions: (0..self.partitions)
                        .map(|id| PartitionResponse {
                            id,
                            created_at: 0,
                            segments_count: 1,
                            current_offset: 0,
                            size_bytes: 0,
                            messages_count: 0,
                            context: PartitionContext {
                                incarnation: 1,
                                owner_generation: 0,
                                metadata_op: 1,
                            },
                            members: vec![0],
                            in_sync_members: vec![0],
                        })
                        .collect(),
                }
                .to_bytes()
            }
            // Such as a heartbeat.
            _ => Bytes::new(),
        }
    }

    const fn topic(&self, name: WireName) -> TopicResponse {
        TopicResponse {
            id: 1,
            created_at: 0,
            partitions_count: self.partitions,
            size_bytes: 0,
            messages_count: 0,
            name,
            options: WireOptions::empty(),
            derived_options: WireOptions::empty(),
        }
    }
}

fn code_of(request: &RequestHeader) -> u32 {
    if request.operation == Operation::Register {
        return LOGIN_REGISTER_CODE;
    }
    if request.operation == Operation::NonReplicated {
        return u32::from_le_bytes(request.reserved);
    }
    request.operation.to_command_code().unwrap_or_default()
}

/// The reply to a request that commits nothing.
fn answer(request: &RequestHeader, body: &[u8]) -> BytesMut {
    let header = ReplyHeader {
        command: Command::Reply,
        operation: Operation::NonReplicated,
        request: request.request,
        size: frame_size(body.len()),
        ..ReplyHeader::default()
    };
    let mut reply = start_frame(&header);
    reply.extend_from_slice(body);
    reply
}

/// The reply to a write that committed at `op`.
fn committed(request: &RequestHeader, op: u64, body: &SendMessagesResponse) -> BytesMut {
    let prepare = PrepareHeader {
        operation: request.operation,
        client: request.client,
        request: request.request,
        request_checksum: request.request_checksum,
        partition_incarnation: request.partition_incarnation,
        op,
        ..PrepareHeader::default()
    };
    let header = ReplyHeader::from_prepare(&prepare, frame_size(body.encoded_size()));
    let mut reply = start_frame(&header);
    body.encode(&mut reply);
    reply
}

#[expect(clippy::expect_used, reason = "the replies are small")]
fn frame_size(body_size: usize) -> u32 {
    u32::try_from(HEADER_SIZE + body_size).expect("a small reply")
}

/// The header, with room for the body after it.
fn start_frame(header: &ReplyHeader) -> BytesMut {
    let mut frame = BytesMut::with_capacity(header.size as usize);
    frame.extend_from_slice(bytemuck::bytes_of(header));
    frame
}
