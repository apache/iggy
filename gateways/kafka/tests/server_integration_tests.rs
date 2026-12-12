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

//! Tests `read_frame` over a real TCP connection: a valid frame, the invalid lengths it refuses,
//! and a pipelined frame that it leaves for the next read.
#![expect(
    clippy::expect_used,
    clippy::shadow_unrelated,
    clippy::unwrap_used,
    unused_results,
    reason = "test code stops at the first broken assumption, discards the results that it does \
              not assert on and reuses names from one step to the next"
)]

#[path = "common/codec.rs"]
mod codec;

use std::time::Duration;

use bytes::{BufMut, BytesMut};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};

use codec::Encoder;
use iggy_gateway_kafka::server::read_frame;

async fn tcp_pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let client = tokio::spawn(async move { TcpStream::connect(addr).await.unwrap() });
    let (server, _) = listener.accept().await.unwrap();
    let client = client.await.unwrap();
    (client, server)
}

#[tokio::test]
async fn read_frame_reads_valid_payload() {
    let (mut client, mut server) = tcp_pair().await;

    let mut enc = Encoder::with_capacity(64);
    enc.write_i16(18);
    enc.write_i16(3);
    enc.write_i32(123);
    enc.write_nullable_string(Some("test-client")).unwrap();
    let payload = enc.freeze();

    let mut frame = BytesMut::with_capacity(4 + payload.len());
    frame.extend_from_slice(
        &i32::try_from(payload.len())
            .expect("test payload fits i32")
            .to_be_bytes(),
    );
    frame.extend_from_slice(&payload);
    client.write_all(&frame).await.unwrap();

    let parsed = read_frame(
        &mut server,
        4096,
        Duration::from_secs(5),
        Duration::from_secs(1),
    )
    .await
    .unwrap();
    assert_eq!(parsed, payload);
}

#[tokio::test]
async fn read_frame_rejects_invalid_lengths() {
    let (mut client, mut server) = tcp_pair().await;

    client.write_all(&0i32.to_be_bytes()).await.unwrap();
    let err = read_frame(
        &mut server,
        128,
        Duration::from_secs(5),
        Duration::from_secs(1),
    )
    .await
    .expect_err("zero frame must fail");
    assert!(err.to_string().contains("invalid frame length"));

    // Ensure connection can still be reused for a second scenario by writing a valid new prefix+payload.
    let mut frame = BytesMut::new();
    frame.extend_from_slice(&(200i32).to_be_bytes());
    frame.resize(4 + 200, 0);
    client.write_all(&frame).await.unwrap();
    let err = read_frame(
        &mut server,
        64,
        Duration::from_secs(5),
        Duration::from_secs(1),
    )
    .await
    .expect_err("large frame must fail");
    assert!(err.to_string().contains("exceeds max frame size"));
}

#[tokio::test]
async fn read_frame_does_not_consume_pipelined_frame_bytes() {
    let (mut client, mut server) = tcp_pair().await;

    let payload1 = b"first-request-body-data";
    let payload2 = b"second-pipelined-request";

    // Write both frames in a single syscall so the OS delivers them together.
    // With the old read_buf approach, allocator rounding causes the first read_frame
    // call to consume bytes from payload2, which truncate() then silently discards.
    let mut both = BytesMut::with_capacity(4 + payload1.len() + 4 + payload2.len());
    both.put_i32(i32::try_from(payload1.len()).unwrap());
    both.extend_from_slice(payload1);
    both.put_i32(i32::try_from(payload2.len()).unwrap());
    both.extend_from_slice(payload2);
    client.write_all(&both).await.unwrap();

    let idle_timeout = Duration::from_secs(5);
    let timeout = Duration::from_secs(1);
    let frame1 = read_frame(&mut server, 4096, idle_timeout, timeout)
        .await
        .unwrap();
    let frame2 = read_frame(&mut server, 4096, idle_timeout, timeout)
        .await
        .unwrap();

    assert_eq!(&frame1[..], payload1);
    assert_eq!(&frame2[..], payload2);
}
