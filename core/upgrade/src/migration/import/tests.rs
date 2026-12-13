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

use super::*;
use crate::migration::records::HeaderBytes;
use iggy_binary_protocol::WireUserHeaderEntry;

#[test]
fn given_options_of_both_provenances_when_encoding_should_keep_only_the_asked_one() {
    let options = [
        option("message_expiry", 7, true),
        option("max_topic_size", 9, false),
    ];

    let explicit = wire_options(&options, true).expect("explicit options encode");
    let derived = wire_options(&options, false).expect("derived options encode");

    assert_eq!(keys(&explicit), [b"message_expiry".to_vec()]);
    assert_eq!(keys(&derived), [b"max_topic_size".to_vec()]);
    assert_eq!(
        explicit
            .iter()
            .map(|entry| entry.value.to_vec())
            .collect::<Vec<_>>(),
        [7u64.to_le_bytes().to_vec()]
    );
}

#[test]
fn given_large_or_many_messages_when_splitting_should_bound_each_request() {
    let large = vec![
        message(0, REQUEST_BYTES),
        message(1, REQUEST_BYTES),
        message(2, 1),
    ];
    let many = (0..MAX_IMPORT_REQUEST_MESSAGES as u64 + 2)
        .map(|offset| message(offset, 0))
        .collect::<Vec<_>>();

    assert_eq!(request_end(&large, 0), 1);
    assert_eq!(request_end(&large, 1), 2);
    assert_eq!(request_end(&large, 2), 3);
    assert_eq!(request_end(&many, 0), MAX_IMPORT_REQUEST_MESSAGES);
    assert_eq!(request_end(&many, MAX_IMPORT_REQUEST_MESSAGES), many.len());
}

#[test]
fn given_written_progress_when_reading_it_back_should_return_the_same_prefix() {
    let directory = tempfile::tempdir().expect("progress directory");
    let path = directory.path().join("import-progress.json");
    let progress = ProgressFile {
        manifest: [5; 32],
        partitions: vec![PartitionProgress {
            stream: 3,
            topic: 1,
            partition: 0,
            next_offset: 42,
            chunks: vec![[1; 32], [2; 32]],
        }],
    };

    assert!(
        read_progress(&path)
            .expect("a missing file reads")
            .is_none()
    );
    write_progress(&path, &progress).expect("progress writes");
    let read = read_progress(&path)
        .expect("progress reads")
        .expect("progress exists");

    assert_eq!(read.manifest, progress.manifest);
    assert_eq!(read.partitions.len(), 1);
    assert_eq!(read.partitions[0].next_offset, 42);
    assert_eq!(read.partitions[0].chunks, progress.partitions[0].chunks);
    assert!(!path.with_extension("tmp").exists());
}

fn option(key: &str, value: u64, explicit: bool) -> OptionEntry {
    OptionEntry {
        key: HeaderBytes {
            kind: 2,
            bytes: key.as_bytes().to_vec(),
        },
        value: HeaderBytes {
            kind: 11,
            bytes: value.to_le_bytes().to_vec(),
        },
        explicit,
    }
}

fn keys(options: &WireOptions) -> Vec<Vec<u8>> {
    options
        .iter()
        .map(|entry: WireUserHeaderEntry<'_>| entry.key.to_vec())
        .collect()
}

fn message(offset: u64, payload_bytes: usize) -> ChunkMessage {
    ChunkMessage {
        offset: MessageOffset(offset),
        id: u128::from(offset) + 1,
        timestamp: 1,
        origin_timestamp: 1,
        user_headers: Vec::new(),
        payload: vec![0; payload_bytes],
    }
}
