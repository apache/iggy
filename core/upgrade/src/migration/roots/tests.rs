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
use crate::migration::records::{
    ConsumerGroupEntry, ConsumerGroupId, ConsumerId, HeaderBytes, OptionEntry, PartitionId,
    StreamEntry, StreamId, TopicEntry, TopicId, UserEntry, UserId,
};

type Change = (&'static str, fn(&mut State));

#[test]
fn given_two_identical_reads_when_building_roots_should_match() {
    let state = State::new();

    assert_eq!(state.root(), state.root());
}

#[test]
fn given_users_under_other_source_ids_when_building_roots_should_match() {
    let state = State::new();
    let mut remapped = State::new();
    remapped.catalog.users[0].source_id = UserId(77);

    assert_eq!(state.root(), remapped.root());
}

#[test]
fn given_one_changed_field_when_building_roots_should_differ() {
    let root = State::new().root();
    let changes: [Change; 11] = [
        ("payload", |state| {
            state.messages[1].payload = vec![0, 2, 3].into();
        }),
        ("user headers", |state| {
            state.messages[0].user_headers = vec![9].into();
        }),
        ("timestamp", |state| state.messages[2].timestamp += 1),
        ("origin timestamp", |state| {
            state.messages[2].origin_timestamp += 1;
        }),
        ("message id", |state| state.messages[0].id += 1),
        ("offsets", |state| {
            for message in &mut state.messages {
                message.offset.0 += 1;
            }
        }),
        ("group counter", |state| {
            state.catalog.streams[0].topics[0].next_consumer_group_id += 1;
        }),
        ("option", |state| {
            state.catalog.streams[0].topics[0].options[0].explicit = true;
        }),
        ("external group offset", |state| {
            state.external_groups[0].offset.0 += 1;
        }),
        ("stored offset", |state| state.consumers[0].offset.0 += 1),
        ("username", |state| {
            state.catalog.users[0].username = "writer".to_owned();
        }),
    ];

    for (field, change) in changes {
        let mut state = State::new();
        change(&mut state);
        assert_ne!(state.root(), root, "a changed {field} must change the root");
    }
}

#[test]
fn given_reads_out_of_catalog_order_when_building_should_refuse_them() {
    let state = State::new();
    let mut builder = RootBuilder::new(&state.catalog).expect("catalog is valid");

    assert_eq!(
        builder.message(&state.messages[0]),
        Err(RootError::OutOfOrder { read: "message" })
    );
    assert_eq!(
        builder.begin_partition(key(1)),
        Err(RootError::UnexpectedPartition { key: key(1) })
    );
}

#[test]
fn given_a_skipped_or_repeated_offset_when_building_should_refuse_it() {
    let state = State::new();
    let mut builder = RootBuilder::new(&state.catalog).expect("catalog is valid");
    builder.begin_partition(key(0)).expect("first partition");
    builder.message(&state.messages[0]).expect("first message");

    assert_eq!(
        builder.message(&state.messages[0]),
        Err(RootError::OffsetNotAscending {
            key: key(0),
            offset: 40,
            previous: 40
        })
    );
    assert_eq!(
        builder.message(&state.messages[2]),
        Err(RootError::SkippedOffset {
            key: key(0),
            expected: 41
        })
    );
}

#[test]
fn given_reads_that_stop_early_when_finishing_should_name_the_first_partition_not_read() {
    let state = State::new();
    let mut builder = RootBuilder::new(&state.catalog).expect("catalog is valid");
    builder.begin_partition(key(0)).expect("first partition");
    let retained = builder
        .end_partition(&[], &[], &[])
        .expect("partition ends");

    assert_eq!(retained, RetainedRange::NeverWritten);
    assert_eq!(
        builder.begin_partition(key(0)),
        Err(RootError::UnexpectedPartition { key: key(0) })
    );
    assert_eq!(builder.finish(), Err(RootError::Incomplete { key: key(1) }));
}

struct State {
    catalog: Catalog,
    messages: Vec<ChunkMessage>,
    consumers: Vec<ConsumerOffset>,
    groups: Vec<GroupOffset>,
    external_groups: Vec<GroupOffset>,
}

impl State {
    /// One topic of two partitions: the first holds offsets 40 to 42 after
    /// a trim, the second never held a message.
    fn new() -> Self {
        Self {
            catalog: Catalog {
                streams: vec![StreamEntry {
                    id: StreamId(3),
                    name: "sales".to_owned(),
                    created_at_us: 1,
                    options: Vec::new(),
                    topics: vec![TopicEntry {
                        id: TopicId(5),
                        name: "orders".to_owned(),
                        created_at_us: 2,
                        options: vec![OptionEntry {
                            key: HeaderBytes {
                                kind: 2,
                                bytes: b"compression".to_vec(),
                            },
                            value: HeaderBytes {
                                kind: 2,
                                bytes: b"none".to_vec(),
                            },
                            explicit: false,
                        }],
                        partitions_count: 2,
                        consumer_groups: vec![ConsumerGroupEntry {
                            id: ConsumerGroupId(2),
                            name: "billing".to_owned(),
                        }],
                        next_consumer_group_id: 4,
                    }],
                }],
                users: vec![UserEntry {
                    source_id: UserId(3),
                    target_id: UserId(1),
                    username: "reader".to_owned(),
                    active: true,
                    permissions: None,
                }],
            },
            messages: (40..43)
                .map(|offset| ChunkMessage {
                    offset: MessageOffset(offset),
                    id: u128::from(offset),
                    timestamp: 1_000 + offset,
                    origin_timestamp: 500,
                    user_headers: bytes::Bytes::new(),
                    payload: vec![1, 2, 3].into(),
                })
                .collect(),
            consumers: vec![ConsumerOffset {
                consumer: ConsumerId(8),
                offset: MessageOffset(41),
            }],
            external_groups: vec![GroupOffset {
                group: ConsumerGroupId(2),
                offset: MessageOffset(40),
            }],
            groups: vec![GroupOffset {
                group: ConsumerGroupId(2),
                offset: MessageOffset(42),
            }],
        }
    }

    fn root(&self) -> Digest {
        let mut builder = RootBuilder::new(&self.catalog).expect("catalog is valid");
        builder.begin_partition(key(0)).expect("first partition");
        for message in &self.messages {
            builder.message(message).expect("messages ascend");
        }
        let _: RetainedRange = builder
            .end_partition(&self.consumers, &self.groups, &self.external_groups)
            .expect("first partition ends");
        builder.begin_partition(key(1)).expect("second partition");
        let _: RetainedRange = builder
            .end_partition(&[], &[], &[])
            .expect("second partition ends");
        builder.finish().expect("every partition read")
    }
}

fn key(partition: u32) -> PartitionKey {
    PartitionKey {
        stream: StreamId(3),
        topic: TopicId(5),
        partition: PartitionId(partition),
    }
}

#[test]
fn given_a_copied_prefix_when_hashing_the_suffix_should_match_native_readback() {
    let state = State::new();
    for cut in 0..=state.messages.len() {
        let prefix = state.messages[..cut]
            .iter()
            .fold(Digest([0; 32]), extend_root);
        let resumed = state.messages[cut..].iter().fold(prefix, extend_root);
        let mut builder = RootBuilder::new(&state.catalog).unwrap();
        let retained = RetainedRange::Messages(
            OffsetInterval::new(MessageOffset(40), MessageOffset(42)).unwrap(),
        );
        builder.copied_partition(key(0), retained, resumed).unwrap();
        assert_eq!(
            builder
                .end_partition(&state.consumers, &state.groups, &state.external_groups)
                .unwrap(),
            retained
        );
        builder
            .copied_partition(key(1), RetainedRange::NeverWritten, Digest([0; 32]))
            .unwrap();
        let _empty = builder.end_partition(&[], &[], &[]).unwrap();
        assert_eq!(
            builder.finish().unwrap(),
            state.root(),
            "resumed after {cut} messages"
        );
    }
}

#[test]
fn given_a_payload_larger_than_one_hash_block_when_copying_should_match_the_canonical_bytes() {
    let mut message = State::new().messages.remove(0);
    message.payload = (0..=u8::MAX)
        .cycle()
        .take(2 * 64 * 1024 + 17)
        .collect::<Vec<_>>()
        .into();
    let previous = Digest([19; 32]);
    let mut encoded = Encoder::new();
    encoded.u64(message.offset.0);
    encoded.u128(message.id);
    encoded.u64(message.timestamp);
    encoded.u64(message.origin_timestamp);
    encoded.blob(&message.user_headers);
    encoded.blob(&message.payload);
    let bytes = encoded.into_bytes();
    let mut content = blake3::Hasher::new();
    let mut prefix = message_hasher(previous);
    message.hash_into([&mut content, &mut prefix]);
    assert_eq!(content.finalize(), blake3::hash(&bytes));
    let mut expected = message_hasher(previous);
    let _updated = expected.update(&bytes);
    assert_eq!(prefix.finalize(), expected.finalize());
    assert_eq!(
        extend_root(previous, &message),
        Digest(*expected.finalize().as_bytes())
    );
}
