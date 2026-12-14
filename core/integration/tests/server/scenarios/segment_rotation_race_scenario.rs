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

//! This scenario fixes the bug that occurred when concurrent message sends race with segment rotation:
//! 1. Task A commits journal, ensures indexes for segment N, starts async save
//! 2. Task B's send triggers segment rotation (`handle_full_segment`)
//! 3. Task B clears segment N's indexes or creates segment N+1 with None indexes
//! 4. Task A calls `active_indexes().unwrap()` - panics because indexes are None
//!
//! This test uses:
//! - The smallest segment size a topic may declare (1 MiB), with a payload
//!   sized so the burst still rolls a few hundred segments (see
//!   `PAYLOAD_FILLER_LEN`)
//! - 8 concurrent producers (2 per protocol: TCP, HTTP, QUIC, WebSocket)
//! - All producers write to the same partition for maximum lock contention

use iggy::prelude::*;
use iggy_common::TransportProtocol;
use integration::harness::TestHarness;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use sysinfo::{Pid, ProcessesToUpdate, System};
use tokio::task::JoinSet;

const STREAM_NAME: &str = "race-test-stream";
const TOPIC_NAME: &str = "race-test-topic";
const PRODUCERS_PER_PROTOCOL: usize = 2;
const PARTITION_ID: u32 = 0;
const TEST_DURATION_SECS: u64 = 10;
const MESSAGES_PER_BATCH: usize = 5;
const SEGMENT_SIZE: u64 = 1024 * 1024;
/// Filler appended to each payload. A topic segment cannot go below 1 MiB, so
/// rotation frequency has to come from message volume instead. Measured over
/// the 10-second burst: no filler writes ~28 MiB and rolls ~27 segments, while
/// this rolls ~240 at the same server memory footprint. The old 512 B cap
/// rolled one per batch (~50k), which no legal segment size can reproduce.
const PAYLOAD_FILLER_LEN: usize = 2 * 1024;
/// Final server RSS. Measured from 207 MiB at start, the burst ends near
/// 282 MiB after ~240 segments when this test runs alone, and near 314 MiB
/// after 83 segments inside a loaded parallel suite. Growth tracks neither
/// segments nor bytes, and the heap levels off during the burst. The cap
/// leaves room for that variance and still catches unbounded cache growth,
/// such as the earlier 760 MB class.
const MAX_ALLOWED_MEMORY_BYTES: u64 = 350 * 1024 * 1024;

/// Runs the segment rotation race condition test with multiple protocols.
/// Uses all available transports from the harness (TCP, HTTP, QUIC, WebSocket).
/// 2 producers are spawned per protocol, all writing to the same partition.
#[expect(
    clippy::cast_precision_loss,
    reason = "the casts only format memory sizes in MB and KiB with one or two decimals, where their rounding does not show"
)]
pub async fn run(harness: &TestHarness) {
    let transports = [
        TransportProtocol::Tcp,
        TransportProtocol::Http,
        TransportProtocol::Quic,
        TransportProtocol::WebSocket,
    ];

    let total_producers = transports.len() * PRODUCERS_PER_PROTOCOL;

    let admin_client = harness
        .server()
        .tcp_client()
        .expect("TCP transport not available")
        .with_root_login()
        .connect()
        .await
        .expect("failed to create admin client");

    let stats = admin_client.get_stats().await.unwrap();
    let server_pid = stats.process_id;
    init_system(&admin_client, total_producers).await;

    let memory_before_load = get_process_memory(server_pid);
    println!(
        "Server memory before load: {:.2} MB",
        memory_before_load as f64 / 1024.0 / 1024.0
    );

    let stop_flag = Arc::new(AtomicBool::new(false));
    let total_messages = Arc::new(AtomicU64::new(0));
    let mut join_set = JoinSet::new();

    let mut global_producer_id = 0usize;
    for transport in transports {
        for local_id in 0..PRODUCERS_PER_PROTOCOL {
            let client = create_client_for_transport(harness, transport).await;

            let stop = stop_flag.clone();
            let counter = total_messages.clone();
            let producer_name = format!("{transport:?}-{local_id}");
            let producer_id = global_producer_id;

            join_set.spawn(async move {
                run_producer(
                    client,
                    producer_id,
                    &producer_name,
                    PARTITION_ID,
                    stop,
                    counter,
                )
                .await;
            });

            global_producer_id += 1;
        }
    }

    tokio::time::sleep(Duration::from_secs(TEST_DURATION_SECS)).await;
    stop_flag.store(true, Ordering::SeqCst);

    while let Some(result) = join_set.join_next().await {
        if let Err(e) = result
            && e.is_panic()
        {
            let panic_info = e.into_panic();
            let panic_msg = panic_info
                .downcast_ref::<&str>()
                .map(|message| (*message).to_string())
                .or_else(|| panic_info.downcast_ref::<String>().cloned())
                .unwrap_or_else(|| "Unknown panic".to_string());
            panic!("Producer task panicked: {panic_msg}");
        }
    }

    let sent = total_messages.load(Ordering::SeqCst);
    println!("Test completed successfully. Total messages sent: {sent}");

    let final_memory = get_process_memory(server_pid);
    println!(
        "Final server memory: {:.2} MB",
        final_memory as f64 / 1024.0 / 1024.0
    );
    let final_stats = admin_client.get_stats().await.unwrap();
    println!(
        "Final segments_count: {} (memory per segment: {:.1} KiB)",
        final_stats.segments_count,
        (final_memory.saturating_sub(memory_before_load)) as f64
            / 1024.0
            / f64::from(final_stats.segments_count.max(1))
    );
    assert!(
        final_memory < MAX_ALLOWED_MEMORY_BYTES,
        "Memory leak detected! Server using {:.2} MB, max allowed is {:.2} MB",
        final_memory as f64 / 1024.0 / 1024.0,
        MAX_ALLOWED_MEMORY_BYTES as f64 / 1024.0 / 1024.0
    );

    cleanup(&admin_client).await;
}

async fn create_client_for_transport(
    harness: &TestHarness,
    transport: TransportProtocol,
) -> IggyClient {
    let server = harness.server();
    let builder = match transport {
        TransportProtocol::Tcp => server.tcp_client().expect("TCP not available"),
        TransportProtocol::Http => server.http_client().expect("HTTP not available"),
        TransportProtocol::Quic => server.quic_client().expect("QUIC not available"),
        TransportProtocol::WebSocket => server.websocket_client().expect("WebSocket not available"),
    };
    builder
        .with_root_login()
        .connect()
        .await
        .expect("failed to connect client")
}

async fn init_system(client: &IggyClient, total_producers: usize) {
    client
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .unwrap();

    client
        .create_topic(
            &Identifier::named(STREAM_NAME).unwrap(),
            TOPIC_NAME,
            &TopicCreateOptions {
                partitions_count: Some(1),
                message_expiry: Some(IggyExpiry::NeverExpire),
                segment_size: Some(IggyByteSize::from(SEGMENT_SIZE)),
                messages_required_to_save: Some(32),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .unwrap();

    println!(
        "Created stream and topic with 1 partition, {total_producers} producers will contend for it"
    );
}

async fn run_producer(
    client: IggyClient,
    producer_id: usize,
    producer_name: &str,
    partition_id: u32,
    stop: Arc<AtomicBool>,
    counter: Arc<AtomicU64>,
) {
    let mut batch_num = 0u64;

    while !stop.load(Ordering::SeqCst) {
        let mut messages = Vec::with_capacity(MESSAGES_PER_BATCH);

        for i in 0..MESSAGES_PER_BATCH {
            let payload = format!(
                "p{}:b{}:m{}{}",
                producer_id,
                batch_num,
                i,
                "x".repeat(PAYLOAD_FILLER_LEN)
            );
            let message = IggyMessage::builder()
                .payload(payload.into_bytes().into())
                .build()
                .unwrap();
            messages.push(message);
        }

        match client
            .send_messages(
                &Identifier::named(STREAM_NAME).unwrap(),
                &Identifier::named(TOPIC_NAME).unwrap(),
                &Partitioning::partition_id(partition_id),
                &mut messages,
            )
            .await
        {
            Ok(_) => {
                counter.fetch_add(MESSAGES_PER_BATCH as u64, Ordering::SeqCst);
                batch_num += 1;
            }
            Err(e) => {
                panic!("Producer {producer_name} send error: {e}");
            }
        }
    }

    println!(
        "Producer {producer_name} (partition {partition_id}) stopped after {batch_num} batches"
    );
}

async fn cleanup(client: &IggyClient) {
    client
        .delete_stream(&Identifier::named(STREAM_NAME).unwrap())
        .await
        .unwrap();
}

fn get_process_memory(pid: u32) -> u64 {
    let mut sys = System::new().expect("sysinfo supports this platform");
    sys.refresh_processes(ProcessesToUpdate::Some(&[Pid::from_u32(pid)]), true);
    sys.process(Pid::from_u32(pid))
        .map_or(0, sysinfo::Process::memory)
}
