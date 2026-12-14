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
    let manifest = Digest::of(b"manifest");
    let key = PartitionKey {
        stream: StreamId(3),
        topic: TopicId(1),
        partition: PartitionId(0),
    };
    let chain = || {
        BTreeMap::from([(
            key,
            ChunkChain::resume(manifest, key, MessageOffset(40), vec![]),
        )])
    };
    let first = ProgressEntry {
        version: PROGRESS_VERSION,
        manifest,
        stream: 3,
        topic: 1,
        partition: 0,
        ordinal: 0,
        first: 40,
        next_offset: 42,
        chunk: Digest::of(b"one"),
        payload_bytes: 12,
    };
    let second = ProgressEntry {
        ordinal: 1,
        first: 42,
        next_offset: 45,
        chunk: Digest::of(b"two"),
        payload_bytes: 9,
        ..first
    };
    let mut chains = chain();
    read_progress(&path, manifest, &mut chains).unwrap();
    write_progress(&path, &first).unwrap();
    let valid = fs::metadata(&path).unwrap().len();
    write_progress(&path, &second).unwrap();
    let full = fs::metadata(&path).unwrap().len();
    let file = File::options().write(true).open(&path).unwrap();
    file.set_len(full - 5).unwrap();
    read_progress(&path, manifest, &mut chains).unwrap();
    assert_eq!(fs::metadata(&path).unwrap().len(), valid);
    assert_eq!(chains[&key].next_offset(), MessageOffset(42));
    write_progress(&path, &second).unwrap();
    let mut replayed = chain();
    read_progress(&path, manifest, &mut replayed).unwrap();
    assert_eq!(replayed[&key].next_ordinal(), 2);
    assert_eq!(replayed[&key].last_digest(), second.chunk);
    assert_eq!(replayed[&key].appended(), (5, 21));
    let mut bytes = fs::read(&path).unwrap();
    bytes[10] ^= 1;
    fs::write(&path, bytes).unwrap();
    assert!(matches!(
        read_progress(&path, manifest, &mut chain()),
        Err(TransferError::CorruptProgress { .. })
    ));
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
        user_headers: bytes::Bytes::new(),
        payload: vec![0; payload_bytes].into(),
    }
}

#[test]
fn given_a_target_user_when_formatting_debug_should_hide_the_password() {
    let user = super::super::export::TargetUser {
        id: 1,
        username: "alice".to_owned(),
        password: "not-for-logs".to_owned(),
    };
    let output = format!("{user:?}");
    assert!(output.contains("alice"));
    assert!(!output.contains("not-for-logs"));
}
