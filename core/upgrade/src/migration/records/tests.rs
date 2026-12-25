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
use crate::migration::roots::extend_root;

#[test]
fn given_a_committed_deletion_when_recording_the_range_should_preserve_and_check_the_watermark() {
    let source = manifest();
    let mut partitions = source.partitions.clone();
    partitions[0].deleted_up_to_offset = 39;
    let valid = Manifest::new(identity(), catalog(), partitions.clone()).unwrap();
    assert_ne!(valid.digest, source.digest);
    assert_eq!(Manifest::decode(&valid.encode()).unwrap(), valid);
    partitions[0].deleted_up_to_offset = 40;
    assert!(matches!(
        Manifest::new(identity(), catalog(), partitions),
        Err(RecordError::DeletedPrefix { .. })
    ));
}

#[test]
fn given_a_copy_in_progress_when_hashing_a_chunk_should_preserve_both_digests() {
    let source = manifest();
    let partition = key(1, 2, 0);
    let previous = genesis(source.digest, partition);
    let original = chunk(&source, partition, 0, previous, 40, 3);
    let root = Digest([5; 32]);
    let expected = original.messages.iter().fold(root, extend_root);
    let (built, extended) = MessageChunk::new_with_root(
        source.digest,
        partition,
        0,
        previous,
        original.messages.clone(),
        Some(root),
    )
    .unwrap();
    assert_eq!(built, original);
    assert_eq!(extended, Some(expected));
}

#[test]
fn given_every_record_when_round_tripping_should_decode_what_was_encoded() {
    let manifest = manifest();
    let chunk = chunk(
        &manifest,
        key(1, 2, 0),
        0,
        genesis(manifest.digest, key(1, 2, 0)),
        40,
        3,
    );
    let offsets = offsets(&manifest, key(1, 2, 0));
    let final_manifest = final_manifest(&manifest, &chunk, &offsets);

    assert_eq!(Manifest::decode(&manifest.encode()), Ok(manifest.clone()));
    assert_eq!(MessageChunk::decode(&chunk.encode()), Ok(chunk.clone()));
    assert_eq!(OffsetsRecord::decode(&offsets.encode()), Ok(offsets));
    let decoded = FinalManifest::decode(&final_manifest.encode()).expect("final manifest decodes");
    assert_eq!(decoded, final_manifest);
    assert_eq!(decoded.validate(&manifest), Ok(()));
    assert_eq!(record_kind(&chunk.encode()), Ok(RecordKind::Chunk));
}

#[test]
fn given_a_record_cut_anywhere_when_decoding_should_refuse_it_as_truncated() {
    let manifest = manifest();
    let bytes = manifest.encode();

    for length in [0, 1, 6, 7, bytes.len() / 2, bytes.len() - 1] {
        let refused = Manifest::decode(&bytes[..length]).expect_err("a cut record is refused");
        assert!(
            matches!(refused, RecordError::Truncated { .. }),
            "length {length}: {refused:?}"
        );
    }
}

#[test]
fn given_bytes_after_a_record_when_decoding_should_refuse_them() {
    let mut bytes = offsets(&manifest(), key(1, 2, 0)).encode();
    bytes.push(0);

    assert_eq!(
        OffsetsRecord::decode(&bytes),
        Err(RecordError::TrailingBytes { remaining: 1 })
    );
}

#[test]
fn given_an_unknown_schema_kind_or_feature_when_decoding_should_refuse_it() {
    let manifest = manifest();
    let mut schema = manifest.encode();
    schema[1] = 2;
    let mut kind = manifest.encode();
    kind[0] = 9;
    let mut features = manifest.encode();
    let features_at = 1 + 2 + 4 + 16 + 16 + 16 + 8 + 2;
    features[features_at] |= 1 << 7;

    assert_eq!(
        Manifest::decode(&schema),
        Err(RecordError::UnknownSchema { found: 2 })
    );
    assert_eq!(
        Manifest::decode(&kind),
        Err(RecordError::UnknownRecordKind { found: 9 })
    );
    assert_eq!(
        Manifest::decode(&features),
        Err(RecordError::UnknownFeatures { bits: 1 << 7 })
    );
    assert_eq!(
        OffsetsRecord::decode(&manifest.encode()),
        Err(RecordError::UnexpectedRecordKind {
            expected: RecordKind::Offsets,
            found: RecordKind::Manifest,
        })
    );
}

#[test]
fn given_a_count_larger_than_the_bytes_when_decoding_should_refuse_before_allocating() {
    let manifest = manifest();
    let record = offsets(&manifest, key(1, 2, 0));
    let mut bytes = record.encode();
    let count_at = 1 + 2 + 4 + 32 + 12;
    bytes[count_at..count_at + 4].copy_from_slice(
        &u32::try_from(MAX_OFFSET_ENTRIES)
            .expect("cap fits u32")
            .to_le_bytes(),
    );
    let mut over_cap = record.encode();
    over_cap[count_at..count_at + 4].copy_from_slice(&u32::MAX.to_le_bytes());

    assert!(matches!(
        OffsetsRecord::decode(&bytes),
        Err(RecordError::Truncated { .. })
    ));
    assert!(matches!(
        OffsetsRecord::decode(&over_cap),
        Err(RecordError::TooMany {
            field: "consumer offsets",
            ..
        })
    ));
}

#[test]
fn given_a_changed_payload_when_decoding_a_chunk_should_refuse_its_digest() {
    let manifest = manifest();
    let chunk = chunk(
        &manifest,
        key(1, 2, 0),
        0,
        genesis(manifest.digest, key(1, 2, 0)),
        40,
        2,
    );
    let mut bytes = chunk.encode();
    let last = bytes.len() - 1;
    bytes[last] ^= 1;

    assert_eq!(
        MessageChunk::decode(&bytes),
        Err(RecordError::DigestMismatch { record: "chunk" })
    );
}

#[test]
fn given_a_chunk_with_a_hole_when_building_should_refuse_it_as_non_contiguous() {
    let manifest = manifest();
    let mut messages = messages(40, 3);
    messages[2].offset = MessageOffset(43);

    let refused = MessageChunk::new(
        manifest.digest,
        key(1, 2, 0),
        0,
        genesis(manifest.digest, key(1, 2, 0)),
        messages,
    );

    assert_eq!(
        refused,
        Err(RecordError::NonContiguous {
            key: key(1, 2, 0),
            ordinal: 0
        })
    );
}

#[test]
fn given_a_chain_when_accepting_in_order_should_append_and_take_an_exact_duplicate() {
    let manifest = manifest();
    let partition = key(1, 2, 0);
    let mut chain = ChunkChain::new(
        manifest.digest,
        manifest.descriptor(partition).expect("partition is listed"),
    )
    .expect("chain starts");
    let first = chunk(&manifest, partition, 0, chain.last_digest(), 40, 3);
    assert_eq!(chain.accept(&first), Ok(ChunkVerdict::Appended));
    let second = chunk(&manifest, partition, 1, first.digest(), 43, 2);

    assert_eq!(chain.accept(&second), Ok(ChunkVerdict::Appended));
    assert_eq!(chain.accept(&first), Ok(ChunkVerdict::Duplicate));
    assert_eq!(chain.next_offset(), MessageOffset(45));
    assert_eq!(chain.next_ordinal(), 2);
    assert_eq!(chain.appended(), (5, 5 * 7));
}

#[test]
fn given_a_chain_when_a_chunk_overlaps_skips_or_conflicts_should_refuse_it() {
    let manifest = manifest();
    let partition = key(1, 2, 0);
    let mut chain = ChunkChain::new(
        manifest.digest,
        manifest.descriptor(partition).expect("partition is listed"),
    )
    .expect("chain starts");
    let first = chunk(&manifest, partition, 0, chain.last_digest(), 40, 3);
    assert_eq!(chain.accept(&first), Ok(ChunkVerdict::Appended));

    let overlap = chunk(&manifest, partition, 1, first.digest(), 42, 2);
    let gap = chunk(&manifest, partition, 1, first.digest(), 44, 2);
    let mut conflicting = chunk(&manifest, partition, 0, first.previous, 40, 3);
    conflicting.messages[1].payload = Bytes::from_static(b"changed");
    conflicting.content = content_digest(&conflicting.messages);
    let skipped = chunk(&manifest, partition, 2, first.digest(), 43, 1);
    let broken = chunk(&manifest, partition, 1, Digest([7; 32]), 43, 1);
    let other_manifest = chunk_under(Digest([9; 32]), partition, 1, first.digest(), 43, 1);

    assert_eq!(
        chain.accept(&overlap),
        Err(RecordError::Overlap {
            key: partition,
            first: 42,
            expected: 43
        })
    );
    assert_eq!(
        chain.accept(&gap),
        Err(RecordError::Gap {
            key: partition,
            first: 44,
            expected: 43
        })
    );
    assert_eq!(
        chain.accept(&conflicting),
        Err(RecordError::ConflictingDuplicate {
            key: partition,
            ordinal: 0
        })
    );
    assert_eq!(
        chain.accept(&skipped),
        Err(RecordError::OrdinalSkipped {
            key: partition,
            ordinal: 2,
            expected: 1
        })
    );
    assert_eq!(
        chain.accept(&broken),
        Err(RecordError::ChainBroken {
            key: partition,
            ordinal: 1
        })
    );
    assert_eq!(
        chain.accept(&other_manifest),
        Err(RecordError::ForeignManifest)
    );
    assert_eq!(chain.next_offset(), MessageOffset(43));
}

#[test]
fn given_a_chunk_ending_at_the_last_offset_when_accepting_should_refuse_the_overflow() {
    let manifest = manifest_with(RetainedRange::Messages(
        OffsetInterval::new(MessageOffset(u64::MAX - 1), MessageOffset(u64::MAX - 1))
            .expect("interval"),
    ));
    let partition = key(1, 2, 0);
    let mut chain = ChunkChain::resume(
        manifest.digest,
        partition,
        MessageOffset(u64::MAX - 1),
        Vec::new(),
    );
    let chunk = chunk(
        &manifest,
        partition,
        0,
        chain.last_digest(),
        u64::MAX - 1,
        2,
    );

    assert_eq!(
        chain.accept(&chunk),
        Err(RecordError::OffsetOverflow { offset: u64::MAX })
    );
}

#[test]
fn given_a_catalog_with_a_bad_entry_when_validating_should_name_the_violation() {
    let mut root_slot = catalog();
    root_slot.users[0].target_id = UserId(0);
    let mut duplicate_topic = catalog();
    duplicate_topic.streams[0].topics[1].name = duplicate_topic.streams[0].topics[0].name.clone();
    let mut counter_at_live = catalog();
    counter_at_live.streams[0].topics[0].next_consumer_group_id = 5;
    let mut counter_too_high = catalog();
    counter_too_high.streams[0].topics[0].next_consumer_group_id = MAX_GROUP_COUNTER + 1;
    let mut unordered = catalog();
    unordered.streams.swap(0, 1);
    let mut stream_out_of_range = catalog();
    stream_out_of_range.streams[1].id =
        StreamId(u32::try_from(MAX_STREAMS).expect("bound fits u32"));

    assert_eq!(
        root_slot.validate(),
        Err(RecordError::RootSlot {
            username: "reader".to_owned()
        })
    );
    assert_eq!(
        duplicate_topic.validate(),
        Err(RecordError::DuplicateName {
            field: "topic",
            name: "orders".to_owned()
        })
    );
    assert_eq!(
        counter_at_live.validate(),
        Err(RecordError::GroupCounter {
            topic: 2,
            counter: 5
        })
    );
    assert_eq!(
        counter_too_high.validate(),
        Err(RecordError::GroupCounter {
            topic: 2,
            counter: MAX_GROUP_COUNTER + 1
        })
    );
    assert_eq!(
        unordered.validate(),
        Err(RecordError::OutOfOrder { field: "streams" })
    );
    assert!(matches!(
        stream_out_of_range.validate(),
        Err(RecordError::IdOutOfRange {
            field: "stream",
            ..
        })
    ));
}

#[test]
fn given_a_catalog_whose_highest_group_was_deleted_when_validating_should_keep_the_counter() {
    let catalog = catalog();

    assert_eq!(catalog.validate(), Ok(()));
    assert_eq!(catalog.streams[0].topics[0].next_consumer_group_id, 9);
    assert_eq!(
        catalog.streams[0].topics[0]
            .consumer_groups
            .last()
            .map(|group| group.id),
        Some(ConsumerGroupId(5))
    );
}

#[test]
fn given_descriptors_that_miss_a_partition_when_building_a_manifest_should_refuse_them() {
    let mut partitions = descriptors(RetainedRange::NeverWritten);
    let _: PartitionDescriptor = partitions.remove(1);

    assert_eq!(
        Manifest::new(identity(), catalog(), partitions),
        Err(RecordError::DescriptorCoverage)
    );
}

#[test]
fn given_a_final_manifest_that_moves_the_trim_floor_when_validating_should_refuse_it() {
    let manifest = manifest();
    let partition = key(1, 2, 0);
    let chunk = chunk(
        &manifest,
        partition,
        0,
        genesis(manifest.digest, partition),
        40,
        3,
    );
    let offsets = offsets(&manifest, partition);
    let mut moved = final_manifest(&manifest, &chunk, &offsets);
    moved.partitions[0].retained = RetainedRange::Messages(
        OffsetInterval::new(MessageOffset(41), MessageOffset(42)).expect("interval"),
    );
    moved.totals.messages = moved
        .partitions
        .iter()
        .map(|entry| entry.retained.messages())
        .sum();
    let moved = FinalManifest::new(moved.manifest, moved.partitions, moved.totals, moved.root);

    assert_eq!(
        moved.validate(&manifest),
        Err(RecordError::FinalMismatch { key: partition })
    );
}

#[test]
fn given_an_emptied_partition_when_the_sealed_suffix_skips_an_offset_should_refuse_the_manifest() {
    let manifest = manifest();
    let partition = key(1, 2, 0);
    let chunk = chunk(
        &manifest,
        partition,
        0,
        genesis(manifest.digest, partition),
        40,
        3,
    );
    let offsets = offsets(&manifest, partition);
    let mut moved = final_manifest(&manifest, &chunk, &offsets);
    let entry = &mut moved.partitions[2];
    let emptied = entry.key;
    entry.retained = RetainedRange::Messages(
        OffsetInterval::new(MessageOffset(13), MessageOffset(14)).expect("interval"),
    );
    moved.totals.messages += 2;
    let moved = FinalManifest::new(moved.manifest, moved.partitions, moved.totals, moved.root);
    assert_eq!(
        moved.validate(&manifest),
        Err(RecordError::FinalMismatch { key: emptied })
    );
}

#[test]
fn given_empty_offset_only_and_partially_trimmed_prefixes_when_finishing_should_bind_each_prefix() {
    let mut partitions = descriptors(RetainedRange::Messages(
        OffsetInterval::new(MessageOffset(40), MessageOffset(42)).expect("interval"),
    ));
    partitions[0].deleted_up_to_offset = 40;
    assert_eq!(
        Manifest::new(identity(), catalog(), partitions.clone()),
        Err(RecordError::DeletedPrefix { key: key(1, 2, 0) })
    );
    partitions[0].deleted_up_to_offset = 39;
    let manifest = Manifest::new(identity(), catalog(), partitions).expect("trimmed prefix");
    let partition = key(1, 2, 0);
    let chunk = chunk(
        &manifest,
        partition,
        0,
        genesis(manifest.digest, partition),
        40,
        3,
    );
    let record = final_manifest(&manifest, &chunk, &offsets(&manifest, partition));
    assert_eq!(record.validate(&manifest), Ok(()));
    let signed = record.fence_root().expect("root");
    for (index, retained) in [
        (
            1,
            RetainedRange::Emptied {
                next_offset: MessageOffset(5),
            },
        ),
        (2, RetainedRange::NeverWritten),
        (
            2,
            RetainedRange::Emptied {
                next_offset: MessageOffset(13),
            },
        ),
    ] {
        let mut moved = record.clone();
        moved.partitions[index].retained = retained;
        let moved = FinalManifest::new(moved.manifest, moved.partitions, moved.totals, moved.root);
        assert_eq!(
            moved.validate(&manifest),
            Err(RecordError::FinalMismatch {
                key: moved.partitions[index].key
            }),
            "{retained:?}"
        );
        assert_ne!(moved.fence_root().expect("root"), signed, "{retained:?}");
    }
}

#[test]
fn given_a_chain_that_did_not_reach_the_final_end_when_finishing_should_refuse_it() {
    let manifest = manifest();
    let partition = key(1, 2, 0);
    let mut chain = ChunkChain::new(
        manifest.digest,
        manifest.descriptor(partition).expect("partition is listed"),
    )
    .expect("chain starts");
    let chunk = chunk(&manifest, partition, 0, chain.last_digest(), 40, 3);
    let offsets = offsets(&manifest, partition);
    let final_manifest = final_manifest(&manifest, &chunk, &offsets);

    assert_eq!(
        chain.finish(&final_manifest.partitions[0]),
        Err(RecordError::FinalMismatch { key: partition })
    );
    assert_eq!(chain.accept(&chunk), Ok(ChunkVerdict::Appended));
    assert_eq!(chain.finish(&final_manifest.partitions[0]), Ok(()));
}

fn key(stream: u32, topic: u32, partition: u32) -> PartitionKey {
    PartitionKey {
        stream: StreamId(stream),
        topic: TopicId(topic),
        partition: PartitionId(partition),
    }
}

fn identity() -> TransferIdentity {
    TransferIdentity {
        source_cluster: ClusterLifetime(11),
        target_cluster: ClusterLifetime(22),
        migration: MigrationId::try_from(3).expect("id"),
        generation: PlanGeneration(1),
        schema: SCHEMA_VERSION,
        features: FeatureSet::FIRST_PROFILE,
    }
}

fn option(key: &str, value: &[u8], explicit: bool) -> OptionEntry {
    OptionEntry {
        key: HeaderBytes {
            kind: 2,
            bytes: key.as_bytes().to_vec(),
        },
        value: HeaderBytes {
            kind: 12,
            bytes: value.to_vec(),
        },
        explicit,
    }
}

/// Stream 1 holds topic 2, whose groups 1 and 5 live and whose group 8 was
/// deleted, and topic 7. Stream 4 holds nothing. Stream ids 0, 2 and 3 are
/// holes.
fn catalog() -> Catalog {
    Catalog {
        streams: vec![
            StreamEntry {
                id: StreamId(1),
                name: "sales".to_owned(),
                created_at_us: 1_700_000_000_000_000,
                options: Vec::new(),
                topics: vec![
                    TopicEntry {
                        id: TopicId(2),
                        name: "orders".to_owned(),
                        created_at_us: 1_700_000_000_000_001,
                        options: vec![
                            option("compression", b"none", false),
                            option("message_expiry", &u64::MAX.to_le_bytes(), true),
                        ],
                        partitions_count: 2,
                        consumer_groups: vec![
                            ConsumerGroupEntry {
                                id: ConsumerGroupId(1),
                                name: "billing".to_owned(),
                            },
                            ConsumerGroupEntry {
                                id: ConsumerGroupId(5),
                                name: "audit".to_owned(),
                            },
                        ],
                        next_consumer_group_id: 9,
                    },
                    TopicEntry {
                        id: TopicId(7),
                        name: "refunds".to_owned(),
                        created_at_us: 1_700_000_000_000_002,
                        options: Vec::new(),
                        partitions_count: 1,
                        consumer_groups: Vec::new(),
                        next_consumer_group_id: 0,
                    },
                ],
            },
            StreamEntry {
                id: StreamId(4),
                name: "empty".to_owned(),
                created_at_us: 1_700_000_000_000_003,
                options: Vec::new(),
                topics: Vec::new(),
            },
        ],
        users: vec![UserEntry {
            source_id: UserId(3),
            target_id: UserId(1),
            username: "reader".to_owned(),
            active: true,
            permissions: Some(vec![1, 0, 1]),
        }],
    }
}

fn descriptors(first: RetainedRange) -> Vec<PartitionDescriptor> {
    vec![
        PartitionDescriptor {
            deleted_up_to_offset: 0,
            key: key(1, 2, 0),
            retained: first,
        },
        PartitionDescriptor {
            deleted_up_to_offset: 0,
            key: key(1, 2, 1),
            retained: RetainedRange::NeverWritten,
        },
        PartitionDescriptor {
            deleted_up_to_offset: 0,
            key: key(1, 7, 0),
            retained: RetainedRange::Emptied {
                next_offset: MessageOffset(12),
            },
        },
    ]
}

fn manifest_with(first: RetainedRange) -> Manifest {
    Manifest::new(identity(), catalog(), descriptors(first)).expect("manifest is valid")
}

/// Partition 1/2/0 lost offsets below 40 and held 40 to 42 at capture.
fn manifest() -> Manifest {
    manifest_with(RetainedRange::Messages(
        OffsetInterval::new(MessageOffset(40), MessageOffset(42)).expect("interval"),
    ))
}

fn messages(first: u64, count: u64) -> Vec<ChunkMessage> {
    (0..count)
        .map(|index| first + index)
        .map(|offset| ChunkMessage {
            offset: MessageOffset(offset),
            id: u128::from(offset) << 64 | 7,
            timestamp: 1_700_000_000_000_000 + offset % 1_000_000,
            origin_timestamp: 1_699_999_999_000_000 + offset % 1_000_000,
            user_headers: if offset % 2 == 0 {
                vec![1, 2, 3]
            } else {
                Vec::new()
            }
            .into(),
            payload: Bytes::from_static(b"payload"),
        })
        .collect()
}

fn chunk_under(
    manifest: Digest,
    key: PartitionKey,
    ordinal: u64,
    previous: Digest,
    first: u64,
    count: u64,
) -> MessageChunk {
    MessageChunk::new(manifest, key, ordinal, previous, messages(first, count))
        .expect("chunk is valid")
}

fn chunk(
    manifest: &Manifest,
    key: PartitionKey,
    ordinal: u64,
    previous: Digest,
    first: u64,
    count: u64,
) -> MessageChunk {
    chunk_under(manifest.digest, key, ordinal, previous, first, count)
}

fn offsets(manifest: &Manifest, key: PartitionKey) -> OffsetsRecord {
    OffsetsRecord {
        manifest: manifest.digest,
        key,
        consumers: vec![
            ConsumerOffset {
                consumer: ConsumerId(4),
                offset: MessageOffset(41),
            },
            ConsumerOffset {
                consumer: ConsumerId(9),
                offset: MessageOffset(0),
            },
        ],
        groups: vec![GroupOffset {
            group: ConsumerGroupId(5),
            offset: MessageOffset(42),
        }],
        external_groups: vec![GroupOffset {
            group: ConsumerGroupId(5),
            offset: MessageOffset(40),
        }],
    }
}

/// The partitions end where the manifest left them, but 1/2/0 carried
/// `chunk`.
fn final_manifest(
    manifest: &Manifest,
    chunk: &MessageChunk,
    offsets: &OffsetsRecord,
) -> FinalManifest {
    let partitions: Vec<FinalPartition> = manifest
        .partitions
        .iter()
        .map(|descriptor| {
            let carried = descriptor.key == chunk.key;
            FinalPartition {
                key: descriptor.key,
                retained: descriptor.retained,
                chunks: u64::from(carried),
                last_chunk: if carried {
                    chunk.digest()
                } else {
                    genesis(manifest.digest, descriptor.key)
                },
                offsets: offsets.digest(),
            }
        })
        .collect();
    let totals = FinalTotals {
        messages: partitions
            .iter()
            .map(|entry| entry.retained.messages())
            .sum(),
        payload_bytes: chunk.payload_bytes(),
        chunks: 1,
    };
    FinalManifest::new(manifest.digest, partitions, totals, Digest([5; 32]))
}

#[test]
fn given_external_group_offsets_when_hashing_should_distinguish_them_from_native_groups() {
    let mut record = offsets(&manifest(), key(1, 2, 0));
    let before = record.digest();
    std::mem::swap(&mut record.groups, &mut record.external_groups);
    assert_ne!(before, record.digest());
    record.external_groups.push(record.external_groups[0]);
    assert!(OffsetsRecord::decode(&record.encode()).is_err());
}

#[test]
fn given_the_same_ends_when_the_first_message_is_omitted_should_change_the_signed_root() {
    let source = manifest();
    let partition = key(1, 2, 0);
    let first = chunk(
        &source,
        partition,
        0,
        genesis(source.digest, partition),
        40,
        3,
    );
    let mut record = final_manifest(&source, &first, &offsets(&source, partition));
    let signed = record.fence_root().unwrap();
    record.partitions[0].retained =
        RetainedRange::Messages(OffsetInterval::new(MessageOffset(41), MessageOffset(42)).unwrap());
    assert_ne!(record.fence_root().unwrap(), signed);
    assert!(matches!(
        record.validate(&source),
        Err(RecordError::FinalMismatch { .. })
    ));
}

#[test]
fn given_an_unrepresentable_partition_when_signing_a_fence_should_refuse_the_key() {
    let source = manifest();
    let partition = key(1, 2, 0);
    let first = chunk(
        &source,
        partition,
        0,
        genesis(source.digest, partition),
        40,
        3,
    );
    let mut record = final_manifest(&source, &first, &offsets(&source, partition));
    let invalid = key(1, 2, u32::MAX);
    record.partitions[0].key = invalid;
    assert_eq!(
        record.fence_root(),
        Err(RecordError::UnknownPartition { key: invalid })
    );
}

#[test]
fn given_a_chunk_above_the_frame_limit_when_constructing_should_refuse_it_before_encoding() {
    let manifest = manifest();
    let key = key(1, 2, 0);
    let previous = genesis(manifest.digest, key);
    let mut messages = chunk(&manifest, key, 0, previous, 40, 5).messages;
    let payload = Bytes::from(vec![0; MAX_RECORD_BYTES / messages.len()]);
    for message in &mut messages {
        message.payload = payload.clone();
    }
    assert!(matches!(
        MessageChunk::new(manifest.digest, key, 0, previous, messages),
        Err(RecordError::RecordTooLong { .. })
    ));
}

#[test]
fn given_reversed_public_offsets_when_building_a_manifest_should_refuse_before_counting() {
    let reversed = RetainedRange::Messages(OffsetInterval {
        first: MessageOffset(42),
        last: MessageOffset(40),
    });
    let expected = RecordError::ReversedInterval {
        first: 42,
        last: 40,
    };
    assert_eq!(
        Manifest::new(identity(), catalog(), descriptors(reversed)),
        Err(expected.clone())
    );
    let mut existing = manifest();
    existing.partitions[0].retained = reversed;
    assert_eq!(existing.validate(), Err(expected));
}

#[test]
fn given_an_incomplete_or_extended_frame_when_reading_the_kind_should_refuse_it() {
    let mut bytes = manifest().encode();
    for length in [3, FRAME_PREFIX_BYTES - 1, bytes.len() - 1] {
        assert!(matches!(
            record_kind(&bytes[..length]),
            Err(RecordError::Truncated { .. })
        ));
    }
    bytes.push(0);
    assert_eq!(
        record_kind(&bytes),
        Err(RecordError::TrailingBytes { remaining: 1 })
    );
}

#[test]
fn given_a_manifest_body_at_the_limit_when_checking_size_should_include_the_frame_and_digest() {
    let manifest = manifest();
    let mut body = Encoder::new();
    manifest.encode_body(&mut body);
    let overhead = manifest.encode().len() - body.into_bytes().len();
    let limit = MAX_RECORD_BYTES - overhead;
    assert_eq!(Manifest::check_size(limit), Ok(()));
    assert_eq!(
        Manifest::check_size(limit + 1),
        Err(RecordError::RecordTooLong {
            length: MAX_RECORD_BYTES + 1
        })
    );
}
