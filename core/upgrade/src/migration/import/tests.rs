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
use crate::migration::records::{HeaderBytes, OffsetInterval, RetainedRange};
use crate::migration::roots::extend_root;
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
        chunks: 1,
        message_root: Some(Digest::of(b"prefix")),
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
    assert!(
        read_progress(&path, manifest, &mut chains)
            .unwrap()
            .is_empty()
    );
    assert!(write_progress(&path, &[first]).unwrap().is_empty());
    let valid = fs::metadata(&path).unwrap().len();
    assert!(write_progress(&path, &[second]).unwrap().is_empty());
    let full = fs::metadata(&path).unwrap().len();
    let file = File::options().write(true).open(&path).unwrap();
    file.set_len(full - 5).unwrap();
    assert!(
        read_progress(&path, manifest, &mut chains)
            .unwrap()
            .is_empty()
    );
    assert_eq!(fs::metadata(&path).unwrap().len(), valid);
    assert_eq!(chains[&key].next_offset(), MessageOffset(42));
    assert!(write_progress(&path, &[second]).unwrap().is_empty());
    let mut replayed = chain();
    assert!(
        read_progress(&path, manifest, &mut replayed)
            .unwrap()
            .is_empty()
    );
    assert_eq!(replayed[&key].next_ordinal(), 2);
    assert_eq!(replayed[&key].last_digest(), second.chunk);
    assert_eq!(replayed[&key].appended(), (5, 21));
    let compact = fs::read(&path).unwrap();
    assert_eq!(scan_frames(&compact).payloads.len(), 1);
    let mut resumed = chain();
    assert!(
        read_progress(&path, manifest, &mut resumed)
            .unwrap()
            .is_empty()
    );
    assert_eq!(resumed[&key].next_ordinal(), 2);
    assert_eq!(resumed[&key].appended(), (5, 21));
    assert_eq!(resumed[&key].message_root, second.message_root);
    assert_eq!(resumed[&key].accepted(), []);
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

#[test]
fn given_users_when_deriving_a_request_id_should_exclude_their_passwords() {
    let identity = |generation, id, first: &str, second: &str| {
        let users = [(1, first), (id, second)]
            .into_iter()
            .map(|(user_id, password)| WireImportUser {
                user_id,
                user: CreateUserRequest {
                    username: wire_name(&format!("user-{user_id}")).unwrap(),
                    password: password.to_owned(),
                    status: ACTIVE_STATUS,
                    permissions: None,
                    options: WireOptions::empty(),
                },
            })
            .collect();
        catalog_request_id(&WireImportCatalog {
            operation_id: 7,
            generation,
            step: WireImportStep::Users(WireImportUsers { users }),
        })
    };
    let initial = identity(1, 2, "first", "second");
    assert_eq!(initial, identity(1, 2, "changed", "changed too"));
    assert_ne!(initial, identity(2, 2, "first", "second"));
    assert_ne!(initial, identity(1, 3, "first", "second"));
}

#[test]
fn given_an_emptied_partition_when_catching_up_should_preserve_the_trim_floor() {
    let descriptor = PartitionDescriptor {
        key: PartitionKey {
            stream: StreamId(1),
            topic: TopicId(2),
            partition: PartitionId(3),
        },
        deleted_up_to_offset: 9,
        retained: RetainedRange::Emptied {
            next_offset: MessageOffset(10),
        },
    };
    let current = PartitionDescriptor {
        retained: RetainedRange::Messages(OffsetInterval {
            first: MessageOffset(10),
            last: MessageOffset(13),
        }),
        ..descriptor
    };
    assert_eq!(live_range(descriptor, descriptor).unwrap(), descriptor);
    assert_eq!(live_range(descriptor, current).unwrap(), current);
    for changed in [
        PartitionDescriptor {
            deleted_up_to_offset: 0,
            ..current
        },
        PartitionDescriptor {
            retained: RetainedRange::Emptied {
                next_offset: MessageOffset(9),
            },
            ..descriptor
        },
        PartitionDescriptor {
            retained: RetainedRange::Messages(OffsetInterval {
                first: MessageOffset(11),
                last: MessageOffset(13),
            }),
            ..current
        },
    ] {
        assert!(matches!(
            live_range(descriptor, changed),
            Err(TransferError::Record(RecordError::FinalMismatch { .. }))
        ));
    }
}

#[test]
fn given_a_checkpoint_batch_when_restarting_should_recover_the_source_root_and_tip() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("progress");
    let manifest = Digest::of(b"manifest");
    let key = PartitionKey {
        stream: StreamId(1),
        topic: TopicId(2),
        partition: PartitionId(3),
    };
    let start = || ChunkChain::resume(manifest, key, MessageOffset(20), vec![]);
    let mut entry = ProgressEntry::start(manifest, &start());
    for ordinal in 0..CHECKPOINT_CHUNKS {
        let messages = vec![message(20 + ordinal, 3)];
        let reference =
            MessageChunk::new(manifest, key, ordinal, entry.chunk, messages.clone()).unwrap();
        let (chunk, root) = MessageChunk::new_with_root(
            manifest,
            key,
            ordinal,
            entry.chunk,
            messages,
            entry.message_root,
        )
        .unwrap();
        assert_eq!(chunk, reference);
        entry.extend(&chunk, root).unwrap();
    }
    assert!(write_progress(&path, &[entry]).unwrap().is_empty());
    let mut chains = BTreeMap::from([(key, start())]);
    assert!(
        read_progress(&path, manifest, &mut chains)
            .unwrap()
            .is_empty()
    );
    let resumed = &chains[&key];
    assert_eq!(resumed.next_ordinal(), CHECKPOINT_CHUNKS);
    assert_eq!(resumed.last_digest(), entry.chunk);
    assert_eq!(resumed.next_offset(), MessageOffset(20 + CHECKPOINT_CHUNKS));
    assert_eq!(
        resumed.appended(),
        (CHECKPOINT_CHUNKS, 3 * CHECKPOINT_CHUNKS)
    );
    let expected = (20..20 + CHECKPOINT_CHUNKS).fold(Digest([0; 32]), |root, offset| {
        extend_root(root, &message(offset, 3))
    });
    assert_eq!(resumed.message_root, Some(expected));
    let mut skipped = ProgressEntry::start(manifest, resumed);
    skipped.ordinal += 1;
    skipped.next_offset += 1;
    skipped.chunks = 1;
    assert!(matches!(
        skipped.apply(manifest, &mut chains, &path),
        Err(TransferError::CorruptProgress { .. })
    ));
}

#[test]
fn given_three_explicit_chunks_when_replaying_the_middle_one_should_bind_its_previous_digest() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("progress");
    let manifest = Digest::of(b"manifest");
    let key = PartitionKey {
        stream: StreamId(3),
        topic: TopicId(4),
        partition: PartitionId(0),
    };
    let chains = || {
        BTreeMap::from([(
            key,
            ChunkChain::resume(manifest, key, MessageOffset(0), vec![]),
        )])
    };
    let mut state = chains();
    let mut written = ChunkPositions::new();
    let mut chunks = Vec::new();
    for ordinal in 0..3 {
        let chain = &state[&key];
        let chunk = MessageChunk::new(
            manifest,
            key,
            ordinal,
            chain.last_digest(),
            vec![message(ordinal, 1)],
        )
        .expect("chunk");
        let mut entry = ProgressEntry::start(manifest, chain);
        entry.extend(&chunk, None).expect("advance");
        written.extend(write_progress(&path, &[entry]).expect("persist"));
        entry.apply(manifest, &mut state, &path).expect("update");
        chunks.push(chunk);
    }
    let complete = fs::metadata(&path).unwrap().len();
    File::options()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(&[0x01, 0x02])
        .unwrap();
    let mut resumed = chains();
    let positions = read_progress(&path, manifest, &mut resumed).expect("resume");
    assert_eq!(positions, written);
    assert_eq!(fs::metadata(&path).unwrap().len(), complete);
    assert_eq!(resumed[&key].next_ordinal(), 3);
    let mut bytes = fs::read(&path).unwrap();
    bytes[FRAME_HEADER_BYTES] ^= 1;
    fs::write(&path, bytes).unwrap();
    let resent = &mut chunks[1];
    let replay = |chunk: &MessageChunk| {
        verify_saved_chunk(
            &path,
            positions[&(key, chunk.ordinal)],
            manifest,
            key,
            chunk.ordinal,
            chunk.digest(),
        )
    };
    assert_eq!(replay(resent).unwrap(), ChunkVerdict::Duplicate);
    resent.previous = Digest::of(b"other");
    assert!(matches!(
        replay(resent),
        Err(TransferError::Record(RecordError::ConflictingDuplicate {
            ordinal: 1,
            ..
        }))
    ));

    assert!(matches!(
        replay(&chunks[0]),
        Err(TransferError::CorruptProgress { .. })
    ));
}

#[test]
fn given_a_partial_import_when_full_replies_resume_should_grow_back_to_the_page_limit() {
    for maximum in [REQUEST_OFFSETS, 13] {
        let mut limit = next_request_limit(maximum, 1, maximum);
        assert_eq!(limit, 1);
        for expected in [2, 4, 8, 16, 32] {
            limit = next_request_limit(limit, limit, maximum);
            assert_eq!(limit, expected.min(maximum));
        }
        assert_eq!(next_request_limit(limit, 3, maximum), 3);
    }
}
