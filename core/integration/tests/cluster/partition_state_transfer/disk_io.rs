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

use iggy_binary_protocol::batch::decode_batch_slice;
use iggy_common::MIN_TOPIC_SEGMENT_SIZE;
use integration::harness::disk;
use server_common::disk_io::{DataFile, direct_test_supported};

use super::*;

const MODE: &str = "IGGY_PARTITION_DISK_IO";

#[iggy_harness(cluster_nodes = 1, server(partition.disk_io = "buffered"))]
async fn given_graceful_stops_when_switching_disk_io_should_preserve_every_message(
    harness: &mut TestHarness,
) {
    switch_modes(harness, Stop::Graceful).await;
}

#[iggy_harness(cluster_nodes = 1, server(partition.disk_io = "buffered"))]
async fn given_sigkill_when_switching_disk_io_should_preserve_every_message(
    harness: &mut TestHarness,
) {
    switch_modes(harness, Stop::Kill).await;
}

enum Stop {
    Graceful,
    Kill,
}

async fn switch_modes(harness: &mut TestHarness, stop: Stop) {
    if !supported(harness) {
        return;
    }
    let root = harness.node(0).data_path();
    assert_eq!(ServerHandle::disk_io(&root).unwrap(), DiskIo::Buffered);
    let mut client = harness.tcp_root_client().await.unwrap();
    seed_topic(&client, Some(SEGMENT_SIZE_MULTI_ARTIFACT), None).await;
    let mut expected = 0;
    for mode in [DiskIo::Direct, DiskIo::Buffered] {
        produce_bulky(&client, BULKY_SENDS_PER_ROUND, BULKY_PAYLOAD_LEN).await;
        expected += BULKY_SENDS_PER_ROUND;
        if ServerHandle::disk_io(&root).unwrap() == DiskIo::Direct {
            assert_uncached(&root);
        }
        match stop {
            Stop::Graceful => {
                harness.stop_node(0).unwrap();
                let outcome = harness.node(0).last_stop().unwrap();
                assert!(!outcome.killed_after_timeout, "shutdown timed out");
                assert!(outcome.exit_status.is_some_and(|status| status.success()));
            }
            Stop::Kill => harness.kill_node(0).unwrap(),
        }
        let segments = disk::collect_comparable_files(&root, false);
        assert!(segments.len() > 1, "the fixture must seal a segment");
        for (path, bytes) in segments {
            let mut records = bytes.as_slice();
            while !records.is_empty() {
                let batch = decode_batch_slice(records).unwrap_or_else(|error| {
                    panic!("{path} did not end at a batch boundary: {error}")
                });
                records = &records[batch.header.total_size()..];
            }
        }
        harness.node_mut(0).add_env(MODE, mode.to_string());
        harness.restart_server().await.unwrap();
        assert_eq!(ServerHandle::disk_io(&root).unwrap(), mode);
        client = harness.tcp_root_client().await.unwrap();
        assert_messages(&client, expected).await;
    }
}

fn assert_uncached(root: &Path) {
    let runtime = compio::runtime::Runtime::new().unwrap();
    let mut segments = 0;
    let mut journals = 0;
    let _ = walk(root, &mut |path| {
        if is_segment_log(path) {
            segments += 1;
        } else if path.extension().is_some_and(|ext| ext == "wal")
            && path
                .file_stem()
                .is_some_and(|stem| stem.to_string_lossy().starts_with("prepares-"))
        {
            journals += 1;
        } else {
            return false;
        }
        let file = runtime
            .block_on(DataFile::open(path, DiskIo::Direct))
            .unwrap();
        assert_eq!(file.cached_pages().unwrap(), 0, "{}", path.display());
        false
    });
    assert!(segments > 1, "the workload must seal a segment");
    assert!(journals > 0, "the workload must write a partition WAL");
}

async fn assert_messages(client: &IggyClient, expected: u32) {
    let stream = Identifier::named(STREAM_NAME).unwrap();
    let topic = Identifier::named(TOPIC_NAME).unwrap();
    let mut offset = 0;
    while offset < expected {
        let reply = client
            .poll_messages(
                &stream,
                &topic,
                PARTITION_ID,
                &Consumer::default(),
                &PollingStrategy::offset(u64::from(offset)),
                PollOptions {
                    count: expected - offset,
                    ..PollOptions::default()
                },
            )
            .await
            .unwrap();
        assert!(!reply.messages.is_empty(), "missing offset {offset}");
        for message in reply.messages {
            assert_eq!(message.header.offset, u64::from(offset));
            let prefix = bulky_payload_prefix(offset % BULKY_SENDS_PER_ROUND);
            let Some(payload) = message.payload.strip_prefix(prefix.as_bytes()) else {
                panic!("unexpected payload at offset {offset}");
            };
            assert_eq!(payload.len(), BULKY_PAYLOAD_LEN);
            assert!(payload.iter().all(|byte| *byte == b'x'));
            offset += 1;
        }
    }
    assert_eq!(offset, expected);
}

#[tokio::test(flavor = "multi_thread")]
#[parallel]
async fn given_mixed_disk_io_when_transferring_in_both_directions_should_install_identical_logs() {
    const DONOR: usize = 0;
    const OTHER: usize = 1;
    let to_seal = u32::try_from(MIN_TOPIC_SEGMENT_SIZE / BULKY_PAYLOAD_LEN as u64).unwrap();
    for direct in [DONOR, LAGGING_NODE] {
        let mut harness =
            relayed_cluster_with_repair_budget(Some(SNAPSHOT_ONLY_REPAIR_MEMORY_BYTES_MAX));
        if !supported(&harness) {
            return;
        }
        let mut modes = vec![DiskIo::Buffered; harness.cluster_size()];
        modes[direct] = DiskIo::Direct;
        for (node, mode) in modes.iter().enumerate() {
            harness.node_mut(node).add_env(MODE, mode.to_string());
        }
        harness.start().await.unwrap();
        let paths: Vec<_> = harness
            .all_servers()
            .iter()
            .map(ServerHandle::data_path)
            .collect();
        for (root, mode) in paths.iter().zip(modes) {
            assert_eq!(ServerHandle::disk_io(root).unwrap(), mode);
        }
        let client = harness.root_client_for_node(DONOR).await.unwrap();
        seed_topic(&client, Some(MIN_TOPIC_SEGMENT_SIZE), None).await;
        produce_bulky(&client, to_seal, BULKY_PAYLOAD_LEN).await;
        let mut expected: Vec<_> = (0..to_seal).map(bulky_payload_prefix).collect();
        await_installed_payloads(&harness, LAGGING_NODE, &expected).await;
        let padded = if direct == LAGGING_NODE {
            Some(padded_sealed_inode(&paths[direct]).await)
        } else {
            None
        };
        harness.isolate_node(LAGGING_NODE).unwrap();
        produce(&client, ISOLATED_SENDS).await;
        // Only the intended donor can answer the pull.
        harness.isolate_node(OTHER).unwrap();
        harness.heal_node(LAGGING_NODE).unwrap();
        await_marker(&harness, DONOR, FULLY_SERVED_MARKER).await;
        await_marker(&harness, LAGGING_NODE, INSTALL_MARKER).await;
        harness.heal_node(OTHER).unwrap();
        expected.extend((0..ISOLATED_SENDS).map(|id| format!("message-{id}")));
        await_installed_payloads(&harness, LAGGING_NODE, &expected).await;
        disk::wait_for_log_convergence(&paths).await;
        disk::assert_replica_data_identical(&paths, false);
        if let Some(inode) = padded {
            let installed = segment_files(&paths[direct]);
            assert_ne!(installed[&0].0, inode, "the install reused a padded file");
        }
        harness.stop().await.unwrap();
    }
}

// A roll creates an empty active segment. The WAL tail stays in the sealed
// segment until the next append and can still carry the last block's pad.
async fn padded_sealed_inode(root: &Path) -> u64 {
    let deadline = Instant::now() + TRANSFER_BUDGET;
    loop {
        if segment_log_count(root) > 1
            && let Some(path) = walk(root, &mut |path| {
                is_segment_log(path)
                    && segment_length(path).unwrap() < std::fs::metadata(path).unwrap().len()
            })
        {
            return std::fs::metadata(path).unwrap().ino();
        }
        assert!(Instant::now() < deadline, "missing padded sealed WAL tail");
        sleep(MARKER_POLL).await;
    }
}

fn supported(harness: &TestHarness) -> bool {
    compio::runtime::Runtime::new()
        .unwrap()
        .block_on(direct_test_supported(&harness.node(0).data_path()))
}
