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

#![expect(
    clippy::shadow_unrelated,
    reason = "test code reuses names for each step"
)]

use super::{
    Chain, ChainError, ChainRecord, EmptyFrontTrim, EvictionFailure, EvictionJob, HEADER_SIZE,
    HashSource, LiveChain, ObjectPrefix, RECORD_SIZE, SegmentChain, SegmentDigest, SegmentHashes,
    SegmentRecord, append_record, chain_path, create_chain, decode_chain, encode_header,
    hash_segment_file, read_chain,
};
use crate::state_transfer::ChunkHasher;
use std::time::{Duration, Instant};

const PREFIX: ObjectPrefix = ObjectPrefix {
    stream_id: 3,
    topic_id: 5,
    partition_id: 7,
    created_revision: 11,
};

fn hashes_of(bytes: &[u8]) -> SegmentHashes {
    SegmentHashes {
        blake3: *blake3::hash(bytes).as_bytes(),
        crc32c: crc32c::crc32c(bytes),
    }
}

const fn segment(start_offset: u64, source: HashSource) -> SegmentRecord {
    SegmentRecord {
        start_offset,
        end_offset: start_offset + 9,
        start_timestamp: 100,
        end_timestamp: 200,
        max_timestamp: 250,
        size: 4096,
        incarnation: 11,
        hash: [7; 32],
        crc32c: 0x1234_5678,
        source,
        starts_after_gap: false,
    }
}

fn records() -> [ChainRecord; 3] {
    [
        ChainRecord::TrimPoint(0),
        ChainRecord::Sealed(segment(0, HashSource::CommitPath)),
        ChainRecord::Remote(segment(10, HashSource::Disk)),
    ]
}

fn chain_bytes(records: &[ChainRecord]) -> Vec<u8> {
    let mut bytes = encode_header(&PREFIX).to_vec();
    for record in records {
        bytes.extend_from_slice(&record.encode());
    }
    bytes
}

#[test]
fn given_records_when_encoded_and_decoded_should_round_trip() {
    let records = records();
    let chain = decode_chain(&chain_bytes(&records)).unwrap();
    assert_eq!(
        chain,
        Chain {
            prefix: PREFIX,
            records: records.to_vec(),
            valid_len: (HEADER_SIZE + 3 * RECORD_SIZE) as u64,
            torn_tail: false,
        }
    );
}

#[test]
fn given_a_torn_last_record_when_decoded_should_keep_the_whole_ones() {
    let records = records();
    let bytes = chain_bytes(&records);
    let mut garbled = bytes.clone();
    let last = garbled.len() - 1;
    garbled[last] ^= 1;
    for torn in [
        &bytes[..bytes.len() - 1],
        &bytes[..=(bytes.len() - RECORD_SIZE)],
        &garbled,
    ] {
        let chain = decode_chain(torn).unwrap();
        assert!(chain.torn_tail);
        assert_eq!(chain.records, records[..2]);
        assert_eq!(chain.valid_len, (HEADER_SIZE + 2 * RECORD_SIZE) as u64);
    }
}

#[test]
fn given_any_flipped_byte_in_a_middle_record_when_decoded_should_refuse_the_chain() {
    let bytes = chain_bytes(&records());
    for at in HEADER_SIZE..HEADER_SIZE + RECORD_SIZE {
        let mut flipped = bytes.clone();
        flipped[at] ^= 1;
        assert!(
            matches!(decode_chain(&flipped), Err(ChainError::Record { index: 0 })),
            "a flip at byte {at} must not read as a valid record"
        );
    }
}

/// Where a record keeps its flags.
const FLAGS_AT: usize = 2;

/// `record` with `flags`, under a checksum that covers them, so only the
/// flags can refuse it.
fn with_flags(record: &ChainRecord, flags: u8) -> [u8; RECORD_SIZE] {
    let checksum_at = RECORD_SIZE - size_of::<u64>();
    let mut bytes = record.encode();
    bytes[FLAGS_AT] = flags;
    let checksum = consensus::state_artifact_checksum(&bytes[..checksum_at]);
    bytes[checksum_at..].copy_from_slice(&checksum.to_le_bytes());
    bytes
}

/// A chain of `first` and one more record, so `first` is not a torn tail.
fn chain_starting_with(first: &[u8; RECORD_SIZE]) -> Vec<u8> {
    let mut bytes = encode_header(&PREFIX).to_vec();
    bytes.extend_from_slice(first);
    bytes.extend_from_slice(&ChainRecord::TrimPoint(0).encode());
    bytes
}

#[test]
fn given_a_segment_that_starts_after_a_gap_when_its_record_is_encoded_should_decode_with_the_mark()
{
    let after_gap = SegmentRecord {
        starts_after_gap: true,
        ..segment(40, HashSource::CommitPath)
    };
    let records = [
        ChainRecord::Sealed(segment(0, HashSource::CommitPath)),
        ChainRecord::Sealed(after_gap),
        ChainRecord::Remote(after_gap),
    ];

    assert_eq!(records[0].encode()[FLAGS_AT], 0);
    assert_eq!(records[1].encode()[FLAGS_AT], 1);
    assert_eq!(
        decode_chain(&chain_bytes(&records)).unwrap().records,
        records
    );
    assert!(
        after_gap
            .remote_segment(iggy_common::IggyByteSize::from(4096_u64))
            .starts_after_gap
    );
}

/// A record that an earlier build wrote holds zero where the flags are, and
/// reads as a segment that continues the one before it.
#[test]
fn given_a_record_without_flags_when_decoded_should_read_as_no_gap() {
    let record = ChainRecord::Remote(segment(10, HashSource::Disk));
    let bytes = with_flags(&record, 0);

    assert_eq!(bytes, record.encode());
    let chain = decode_chain(&chain_starting_with(&bytes)).unwrap();
    assert!(!chain.records[0].segment().unwrap().starts_after_gap);
}

#[test]
fn given_a_flag_no_build_wrote_when_decoded_should_refuse_the_chain() {
    let sealed = ChainRecord::Sealed(segment(0, HashSource::CommitPath));
    let advance = ChainRecord::Advanced(crate::tiered_floor::AdvanceTieredFloor {
        start: 0,
        up_to: 9,
        hash: [7; 32],
    });
    for (case, bytes) in [
        ("an unknown flag", with_flags(&sealed, 2)),
        ("a known flag beside an unknown one", with_flags(&sealed, 3)),
        (
            "a gap on a trim point",
            with_flags(&ChainRecord::TrimPoint(9), 1),
        ),
        ("a gap on an advance", with_flags(&advance, 1)),
    ] {
        assert!(
            matches!(
                decode_chain(&chain_starting_with(&bytes)),
                Err(ChainError::Record { index: 0 })
            ),
            "{case}"
        );
    }
}

#[test]
fn given_a_damaged_or_short_header_when_decoded_should_refuse_the_chain() {
    let bytes = chain_bytes(&[]);
    for at in 0..HEADER_SIZE {
        let mut flipped = bytes.clone();
        flipped[at] ^= 1;
        assert!(matches!(decode_chain(&flipped), Err(ChainError::Header)));
    }
    assert!(matches!(
        decode_chain(&bytes[..HEADER_SIZE - 1]),
        Err(ChainError::Header)
    ));
}

#[compio::test]
async fn given_a_created_chain_when_records_are_appended_should_read_them_back() {
    let directory = tempfile::tempdir().unwrap();
    let directory = directory.path().to_string_lossy().into_owned();
    assert!(read_chain(&directory).await.unwrap().is_none());
    create_chain(&directory, &PREFIX).await.unwrap();

    let path = chain_path(&directory);
    let mut at = HEADER_SIZE as u64;
    for record in records() {
        append_record(&path, at, &record).await.unwrap();
        at += RECORD_SIZE as u64;
    }
    let chain = read_chain(&directory).await.unwrap().unwrap();
    assert_eq!(chain.prefix, PREFIX);
    assert_eq!(chain.records, records());
    assert_eq!(chain.valid_len, at);
}

#[compio::test]
async fn given_a_torn_tail_when_appending_at_the_valid_length_should_overwrite_it() {
    let directory = tempfile::tempdir().unwrap();
    let directory = directory.path().to_string_lossy().into_owned();
    create_chain(&directory, &PREFIX).await.unwrap();
    let path = chain_path(&directory);
    let [first, second, _] = records();
    append_record(&path, HEADER_SIZE as u64, &first)
        .await
        .unwrap();
    let mut torn = std::fs::read(&path).unwrap();
    torn.extend_from_slice(&second.encode()[..RECORD_SIZE / 2]);
    std::fs::write(&path, &torn).unwrap();

    let chain = read_chain(&directory).await.unwrap().unwrap();
    assert!(chain.torn_tail);
    append_record(&path, chain.valid_len, &second)
        .await
        .unwrap();

    let chain = read_chain(&directory).await.unwrap().unwrap();
    assert!(!chain.torn_tail);
    assert_eq!(chain.records, [first, second]);
}

/// A file spanning more than one read chunk hashes as the whole bytes do, and
/// a shorter size hashes only its prefix.
/// The next eviction starts only after a directory sync made this unlink
/// durable, so a sync that fails must fail the eviction, even on the retry
/// that finds the `.log` already gone.
#[compio::test]
async fn given_a_log_already_unlinked_when_the_directory_cannot_be_synced_should_fail_the_eviction()
{
    let directory = tempfile::tempdir().unwrap();
    let storage = crate::WalStorage::default();
    let evict = |messages_path: std::path::PathBuf| EvictionJob {
        start_offset: 0,
        append: None,
        messages_path: Some(messages_path.to_string_lossy().into_owned()),
    };

    let unsynced = evict(directory.path().join("missing").join("0.log"))
        .execute(&storage)
        .await;
    assert_eq!(unsynced.outcome, Err(EvictionFailure::Sync));

    let log = directory.path().join("0.log");
    std::fs::write(&log, b"log").unwrap();
    assert_eq!(evict(log.clone()).execute(&storage).await.outcome, Ok(()));
    assert!(!log.exists());
    assert_eq!(evict(log).execute(&storage).await.outcome, Ok(()));
}

#[compio::test]
async fn given_a_segment_file_when_hashed_from_disk_should_match_its_bytes() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("00000000000000000000.log");
    let bytes: Vec<u8> = (0..9 << 20)
        .map(|index: u32| index.to_le_bytes()[0])
        .collect();
    std::fs::write(&path, &bytes).unwrap();
    let path = path.to_string_lossy().into_owned();

    let whole = hash_segment_file(
        &path,
        bytes.len() as u64,
        server_common::disk_io::DiskIo::Buffered,
    )
    .await
    .unwrap();
    assert_eq!(whole, hashes_of(&bytes));
    let prefix = hash_segment_file(&path, 1000, server_common::disk_io::DiskIo::Buffered)
        .await
        .unwrap();
    assert_eq!(prefix, hashes_of(&bytes[..1000]));
    assert!(
        hash_segment_file(
            &path,
            bytes.len() as u64 + 1,
            server_common::disk_io::DiskIo::Buffered
        )
        .await
        .is_err()
    );
}

#[test]
fn given_a_floor_advance_when_encoded_should_decode_to_the_same_record() {
    let advance = ChainRecord::Advanced(crate::tiered_floor::AdvanceTieredFloor {
        start: 10,
        up_to: 19,
        hash: [5; 32],
    });
    let mut bytes = encode_header(&PREFIX).to_vec();
    bytes.extend_from_slice(&advance.encode());
    assert_eq!(decode_chain(&bytes).unwrap().records, [advance]);

    // A byte this build never writes in an advance refuses the record.
    let stray = HEADER_SIZE + 40;
    bytes[stray] = 1;
    assert_eq!(decode_chain(&bytes).unwrap().records, Vec::new());
}

#[test]
fn reanchor_only_extends_an_existing_trim_over_an_empty_front() {
    let load = |records: &[ChainRecord]| {
        let chain = decode_chain(&chain_bytes(records)).unwrap();
        SegmentChain::load(String::new(), LiveChain::new(&chain), None).0
    };
    let trim = ChainRecord::TrimPoint(9);
    let retired = ChainRecord::Sealed(segment(0, HashSource::CommitPath));
    let chain = load(&[retired, trim]);
    assert!(matches!(
        chain.prepare_empty_front_trim(10, 100, Some(9)),
        Ok(EmptyFrontTrim::Append(append)) if append.record == ChainRecord::TrimPoint(99)
    ));
    assert!(chain.prepare_empty_front_trim(11, 100, None).is_err());
    assert!(chain.prepare_empty_front_trim(10, 100, Some(20)).is_err());
    assert!(chain.prepare_empty_front_trim(0, 9, None).is_err());
    assert!(matches!(
        load(&[]).prepare_empty_front_trim(0, 100, None),
        Ok(EmptyFrontTrim::Untracked)
    ));
    assert!(matches!(
        load(&[ChainRecord::TrimPoint(99)]).prepare_empty_front_trim(10, 100, None),
        Ok(EmptyFrontTrim::Covered)
    ));
    for live in [
        ChainRecord::Sealed(segment(20, HashSource::Disk)),
        ChainRecord::Remote(segment(20, HashSource::Disk)),
        ChainRecord::Advanced(crate::tiered_floor::AdvanceTieredFloor {
            start: 20,
            up_to: 29,
            hash: [7; 32],
        }),
    ] {
        assert!(
            load(&[trim, live])
                .prepare_empty_front_trim(10, 100, None)
                .is_err()
        );
    }
}

#[test]
fn given_advances_waiting_for_segments_when_one_seals_should_settle_only_those_it_holds() {
    let advanced = |up_to| {
        ChainRecord::Advanced(crate::tiered_floor::AdvanceTieredFloor {
            start: up_to,
            up_to,
            hash: [7; 32],
        })
    };
    let waiting = |chain: &SegmentChain| chain.advances.keys().copied().collect::<Vec<_>>();
    let empty = Chain {
        prefix: PREFIX,
        records: Vec::new(),
        valid_len: HEADER_SIZE as u64,
        torn_tail: false,
    };
    let (mut chain, _) = SegmentChain::load(String::new(), LiveChain::new(&empty), None);
    // The first ends its segment, the second ends inside the next one, and
    // the third is two segments ahead.
    for up_to in [9, 14, 29] {
        assert_eq!(chain.note_appended(&advanced(up_to)), Vec::<u64>::new());
    }

    let first = ChainRecord::Sealed(segment(0, HashSource::CommitPath));
    assert_eq!(chain.note_appended(&first), Vec::<u64>::new());
    assert!(chain.evictable(0, 9));
    assert_eq!(waiting(&chain), [14, 29]);

    let second = ChainRecord::Sealed(segment(10, HashSource::CommitPath));
    assert_eq!(chain.note_appended(&second), [14]);
    assert!(!chain.evictable(10, 19));
    assert_eq!(waiting(&chain), [29]);

    assert_eq!(
        chain.note_appended(&ChainRecord::TrimPoint(29)),
        Vec::<u64>::new()
    );
    assert_eq!(waiting(&chain), Vec::<u64>::new());
    assert_eq!(chain.diverged().keys().copied().collect::<Vec<_>>(), [14]);
}

/// Boot settles every recorded advance again, and reports each one that a
/// sealed segment contradicts, as an append does.
#[test]
fn given_an_advance_a_sealed_segment_contradicts_when_loading_should_return_and_carry_it() {
    let advanced = |up_to, hash| {
        ChainRecord::Advanced(crate::tiered_floor::AdvanceTieredFloor {
            start: up_to,
            up_to,
            hash,
        })
    };
    let records = [
        ChainRecord::Sealed(segment(0, HashSource::CommitPath)),
        ChainRecord::Sealed(segment(10, HashSource::CommitPath)),
        advanced(9, [7; 32]),
        advanced(19, [9; 32]),
    ];
    let chain = decode_chain(&chain_bytes(&records)).unwrap();

    let (chain, diverged) = SegmentChain::load(String::new(), LiveChain::new(&chain), None);

    assert_eq!(diverged, [19]);
    assert!(chain.evictable(0, 9));
    let snapshot = chain.snapshot(&[], 20, std::iter::empty());
    assert!(
        snapshot.records.contains(&advanced(19, [9; 32])),
        "{:?}",
        snapshot.records
    );
}

#[test]
fn given_a_digest_when_fed_in_pieces_should_cover_and_hash_the_whole_bytes() {
    let mut digest = SegmentDigest::new(20);
    digest.update(b"segment ");
    digest.update(b"bytes");
    assert!(digest.covers(20, 13));
    assert!(!digest.covers(20, 12));
    assert!(!digest.covers(0, 13));
    assert_eq!(digest.finalize(), hashes_of(b"segment bytes"));
}

/// The segment cleaner asks every replica on every pass which segments at
/// or below the floor wait for a proof that the store holds them. A replica
/// whose whole history is confirmed answers that without walking it.
#[test]
fn given_a_long_confirmed_history_when_asked_for_unconfirmed_segments_should_not_walk_it() {
    const SEGMENTS: u64 = 100_000;
    const PASSES: u32 = 100;
    let records: Vec<ChainRecord> = (0..SEGMENTS)
        .flat_map(|index| {
            let sealed = segment(index * 10, HashSource::CommitPath);
            [
                ChainRecord::Sealed(sealed),
                ChainRecord::Advanced(crate::tiered_floor::AdvanceTieredFloor {
                    start: sealed.start_offset,
                    up_to: sealed.end_offset,
                    hash: sealed.hash,
                }),
            ]
        })
        .collect();
    let chain = Chain {
        prefix: PREFIX,
        valid_len: (HEADER_SIZE + records.len() * RECORD_SIZE) as u64,
        records,
        torn_tail: false,
    };
    let (chain, _) = SegmentChain::load(String::new(), LiveChain::new(&chain), None);
    let floor = SEGMENTS * 10 - 1;

    let started = Instant::now();
    for _ in 0..PASSES {
        assert_eq!(chain.unconfirmed_through(floor, None).next(), None);
    }

    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(1),
        "{PASSES} passes over {SEGMENTS} confirmed segments took {elapsed:?}"
    );
}

/// A power loss can leave a sealed record that reaches past its segment, and
/// the chain then records the segment again, shorter. Retention through the
/// end of the shorter record retires the segment, the longer record too.
#[test]
fn given_a_shorter_record_that_replaced_a_segment_when_the_trim_point_reaches_it_should_retire_the_segment()
 {
    let longer = SegmentRecord {
        start_offset: 2,
        end_offset: 3,
        ..segment(2, HashSource::CommitPath)
    };
    let shorter = SegmentRecord {
        end_offset: 2,
        hash: [8; 32],
        ..longer
    };
    let after = segment(3, HashSource::CommitPath);
    let records = vec![
        ChainRecord::Sealed(longer),
        ChainRecord::Sealed(shorter),
        ChainRecord::Remote(after),
        ChainRecord::TrimPoint(2),
    ];
    let chain = Chain {
        prefix: PREFIX,
        valid_len: (HEADER_SIZE + records.len() * RECORD_SIZE) as u64,
        records,
        torn_tail: false,
    };

    assert_eq!(
        chain.live_segments().into_keys().collect::<Vec<_>>(),
        [3],
        "the record the shorter one replaced came back"
    );
    let live = LiveChain::new(&chain);
    assert_eq!(live.sealed.keys().copied().collect::<Vec<_>>(), [3]);
    assert_eq!(live.remote_segments(), [after]);
}
