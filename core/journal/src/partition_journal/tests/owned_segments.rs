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

#[compio::test]
async fn reducing_capacity_recovers_existing_history_and_backpressures_new_appends() {
    let directory = tempdir().unwrap();
    let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
        .await
        .unwrap();
    let mut buffer = Owned::<4096>::zeroed(PREPARE_BYTES_MAX);
    let template = prepare(1, 0);
    buffer.as_mut_slice()[..size_of::<PrepareHeader>()]
        .copy_from_slice(&template.as_slice()[..size_of::<PrepareHeader>()]);
    let checksum_body = XxHash3_64::oneshot(&buffer.as_slice()[size_of::<PrepareHeader>()..]);
    let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
        &mut buffer.as_mut_slice()[..size_of::<PrepareHeader>()],
    );
    header.size = u32::try_from(PREPARE_BYTES_MAX).unwrap();
    header.checksum_body = u128::from(checksum_body);
    header.checksum = header.identity_checksum();
    let first = Message::<PrepareHeader>::try_from(buffer).unwrap();
    let second = sized_prepare(2, first.header().checksum, PREPARE_BYTES_MAX);
    let third = prepare(3, second.header().checksum);
    journal.append_buffered(first.into_frozen()).await.unwrap();
    let fourth = prepare(4, third.header().checksum);
    journal.append_buffered(second.into_frozen()).await.unwrap();
    journal.append(third.into_frozen()).await.unwrap();
    drop(journal);
    let mut journal = PartitionPrepareJournal::open_with_options(
        directory.path(),
        42,
        7,
        DiskStorage,
        WalOpenOptions {
            capacity: PARTITION_WAL_CAPACITY_MIN,
            preallocate_segments: false,
            ..WalOpenOptions::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(journal.head(), 3);
    assert!(journal.size_bytes() > PARTITION_WAL_CAPACITY_MIN);
    assert!(journal.append(fourth.clone().into_frozen()).await.is_err());
    journal.checkpoint(3).await.unwrap();
    journal.append(fourth.into_frozen()).await.unwrap();
    assert_eq!(journal.head(), 4);
}

#[test]
fn record_padding_and_state_checksums_cover_the_format() {
    assert_eq!(record_length(256).unwrap(), 4096);
    assert_eq!(record_length(4096).unwrap(), 8192);
    assert!(record_length(PREPARE_BYTES_MAX + 1).is_err());
    let state = JournalState {
        group: 42,
        incarnation: 7,
        ..JournalState::default()
    };
    let mut bytes = state.encode(1);
    assert_eq!(JournalState::decode(bytes.as_slice()).unwrap().0, state);
    bytes.as_mut_slice()[24] ^= 1;
    assert!(JournalState::decode(bytes.as_slice()).is_err());
}

/// Each rejected frontier breaks one bound, and every other bound holds.
#[test]
fn given_one_broken_frontier_bound_when_decoding_should_reject_it() {
    const BLOCK: u64 = PARTITION_WAL_BLOCK_SIZE as u64;
    let valid = JournalState {
        length: BLOCK,
        checkpoint: 1,
        head: 1,
        anchor_known: true,
        checkpoint_prepare: true,
        ..JournalState::default()
    };
    let at_capacity = JournalState {
        length: PARTITION_WAL_CAPACITY_MAX,
        ..valid
    };
    for state in [valid, at_capacity] {
        assert_eq!(
            JournalState::decode(state.encode(1).as_slice()).unwrap().0,
            state
        );
    }
    for (label, state) in [
        (
            "length above the capacity",
            JournalState {
                length: PARTITION_WAL_CAPACITY_MAX + BLOCK,
                ..valid
            },
        ),
        (
            "length off the block size",
            JournalState {
                length: BLOCK + 1,
                ..valid
            },
        ),
        (
            "head below the checkpoint",
            JournalState { head: 0, ..valid },
        ),
        (
            "unanchored head past the checkpoint",
            JournalState {
                anchor_known: false,
                checkpoint_prepare: false,
                head: 2,
                ..valid
            },
        ),
        (
            "checkpoint prepare at checkpoint 0",
            JournalState {
                checkpoint: 0,
                head: 0,
                ..valid
            },
        ),
        (
            "checkpoint prepare on an empty WAL",
            JournalState { length: 0, ..valid },
        ),
        (
            "checkpoint prepare without an anchor",
            JournalState {
                anchor_known: false,
                ..valid
            },
        ),
    ] {
        assert!(
            JournalState::decode(state.encode(1).as_slice()).is_err(),
            "{label}"
        );
    }
}

#[test]
fn given_segment_storage_when_decoding_should_require_segment_references() {
    const SEGMENT_AGE_MICROS: u64 = 600_000_000;
    let cursor = SegmentCursor {
        generation: 0,
        position: SegmentPosition::default(),
        placed: false,
    };
    for (bodies, max_age) in [
        (SegmentBodies::Whole, None),
        (SegmentBodies::Whole, Some(SEGMENT_AGE_MICROS)),
        (SegmentBodies::Placed, None),
        (SegmentBodies::Placed, Some(SEGMENT_AGE_MICROS)),
        (SegmentBodies::Either, None),
        (SegmentBodies::Either, Some(SEGMENT_AGE_MICROS)),
    ] {
        let referenced = JournalState {
            segment_references: true,
            segment_storage: Some(SegmentState {
                bodies,
                max_size: PARTITION_WAL_BLOCK_SIZE as u64,
                max_age,
                next_generation: 1,
                // An either-shape layout keeps each cursor's shape.
                tail: SegmentCursor {
                    placed: bodies != SegmentBodies::Whole,
                    ..cursor
                },
                checkpoint: SegmentCursor {
                    placed: bodies == SegmentBodies::Placed,
                    ..cursor
                },
            }),
            ..JournalState::default()
        };
        assert_eq!(
            JournalState::decode(referenced.encode(1).as_slice())
                .unwrap()
                .0,
            referenced,
            "bodies {bodies:?}, age {max_age:?}"
        );
        let unreferenced = JournalState {
            segment_references: false,
            ..referenced
        };
        assert!(
            JournalState::decode(unreferenced.encode(1).as_slice()).is_err(),
            "bodies {bodies:?}, age {max_age:?}"
        );
    }
}

/// The floor holds two prepares of the largest size, each padded to its
/// record: 2 * (64 MiB + 4096) bytes. The ceiling is 4 GiB.
#[test]
fn given_capacities_around_the_bounds_when_validating_open_options_should_accept_only_aligned_ones_inside()
 {
    const BLOCK: u64 = PARTITION_WAL_BLOCK_SIZE as u64;
    const FLOOR: u64 = 134_225_920;
    const CEILING: u64 = 4_294_967_296;
    let validate = |capacity| {
        WalOpenOptions {
            capacity,
            ..WalOpenOptions::default()
        }
        .validate()
    };
    for capacity in [FLOOR, CEILING] {
        assert!(validate(capacity).is_ok(), "{capacity}");
    }
    for capacity in [FLOOR - BLOCK, CEILING + BLOCK, FLOOR + 1] {
        assert!(validate(capacity).is_err(), "{capacity}");
    }
}

/// Every build reads these bytes of a frontier block, so they must not
/// move: the publication sequence right after the sealed magic at 208,
/// then the age bound and the first stamps of the tail and the checkpoint.
#[test]
fn given_an_aged_layout_when_encoding_a_frontier_should_place_the_sequence_and_age_fields_at_fixed_offsets()
 {
    let cursor = |generation, first_timestamp| SegmentCursor {
        generation,
        position: SegmentPosition {
            start_offset: 0,
            length: 1,
            next_offset: 1,
            first_timestamp,
        },
        placed: false,
    };
    let state = JournalState {
        segment_references: true,
        segment_storage: Some(SegmentState {
            bodies: SegmentBodies::Whole,
            max_size: PARTITION_WAL_BLOCK_SIZE as u64,
            max_age: Some(11),
            next_generation: 3,
            tail: cursor(2, 22),
            checkpoint: cursor(1, 33),
        }),
        ..JournalState::default()
    };
    let encoded = state.encode(44);
    let bytes = encoded.as_slice();
    let field = |offset: usize| u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap());

    assert_eq!(&bytes[208..216], STATE_MAGIC);
    assert_eq!(
        [field(216), field(224), field(232), field(240)],
        [44, 11, 22, 33]
    );
}

/// Each refused reference breaks one rule, and every other rule holds.
#[test]
fn given_one_broken_rule_when_validating_a_segment_reference_should_refuse_it() {
    const HEADER: usize = size_of::<PrepareHeader>();
    let valid_header = *segment_prepare(1, 0, 0, BATCH_HEADER_SIZE + 64).header();
    let frame = valid_header.size as usize;
    let check = |header: PrepareHeader, frame: usize, reference: SegmentReference| {
        reference.validate(&header, frame)
    };
    let fitting = |frame: usize| SegmentReference {
        generation: 1,
        start_offset: 0,
        position: 0,
        length: (frame - HEADER) as u64,
    };
    let sized = |frame: usize| PrepareHeader {
        size: u32::try_from(frame).unwrap(),
        ..valid_header
    };
    let smallest = HEADER + BATCH_HEADER_SIZE;

    assert!(check(valid_header, frame, fitting(frame)).is_ok());
    assert!(check(sized(smallest), smallest, fitting(smallest)).is_ok());
    for (label, header, frame, reference) in [
        (
            "not a prepare",
            PrepareHeader {
                command: Command::Reserved,
                ..valid_header
            },
            frame,
            fitting(frame),
        ),
        (
            "not a message operation",
            PrepareHeader {
                operation: Operation::RollSegment,
                ..valid_header
            },
            frame,
            fitting(frame),
        ),
        (
            "size other than the frame",
            sized(frame + 1),
            frame,
            fitting(frame),
        ),
        (
            "frame shorter than a batch header",
            sized(smallest - 1),
            smallest - 1,
            fitting(smallest - 1),
        ),
        (
            "frame above the prepare bound",
            sized(PREPARE_BYTES_MAX + 1),
            PREPARE_BYTES_MAX + 1,
            fitting(PREPARE_BYTES_MAX + 1),
        ),
        (
            "length other than the body",
            valid_header,
            frame,
            SegmentReference {
                length: (frame - HEADER + 1) as u64,
                ..fitting(frame)
            },
        ),
        (
            "end past the last position",
            valid_header,
            frame,
            SegmentReference {
                position: u64::MAX,
                ..fitting(frame)
            },
        ),
    ] {
        assert!(check(header, frame, reference).is_err(), "{label}");
    }
}

#[test]
fn given_names_in_a_wal_directory_when_classifying_should_retain_only_numbered_segment_links() {
    for (name, retained) in [
        ("segment-1-2.log", true),
        ("segment-x-2.log", false),
        ("segment-1-x.log", false),
        ("segment-1-2.index", false),
        ("00000000000000000002.log", false),
    ] {
        assert_eq!(is_retained_segment_name(name), retained, "{name}");
    }
}

/// Recovery and the tools that read a copied frontier share this choice,
/// so it has to be deterministic even for two slots of one sequence.
#[test]
fn given_two_frontier_slots_when_selecting_should_take_the_higher_sequence_and_the_first_on_a_tie()
{
    let slot = |generation, sequence| {
        JournalState {
            generation,
            ..JournalState::default()
        }
        .encode(sequence)
    };
    let pair =
        |first: Owned<4096>, second: Owned<4096>| [first.as_slice(), second.as_slice()].concat();
    for (bytes, generation, sequence) in [
        (pair(slot(1, 5), slot(2, 6)), 2, 6),
        (pair(slot(1, 6), slot(2, 5)), 1, 6),
        (pair(slot(1, 5), slot(2, 5)), 1, 5),
    ] {
        let (state, newest, verified) = newest_frontier_slot(&bytes);
        assert_eq!(
            (state.map(|state| state.generation), newest, verified),
            (Some(generation), sequence, 2)
        );
    }
}

fn segment_cursor(
    generation: u64,
    start_offset: u64,
    length: u64,
    next_offset: u64,
    first_timestamp: u64,
) -> SegmentCursor {
    SegmentCursor {
        generation,
        position: SegmentPosition {
            start_offset,
            length,
            next_offset,
            first_timestamp,
        },
        placed: false,
    }
}

fn segment_state(
    tail: SegmentCursor,
    checkpoint: SegmentCursor,
    max_age: Option<u64>,
) -> SegmentState {
    SegmentState {
        bodies: SegmentBodies::Whole,
        max_size: 1024 * 1024,
        max_age,
        next_generation: tail.generation.max(checkpoint.generation) + 1,
        tail,
        checkpoint,
    }
}

#[test]
fn given_tail_and_checkpoint_segments_when_asking_a_first_stamp_should_answer_only_for_those_two() {
    let segments = segment_state(
        segment_cursor(3, 9, 64, 10, 200),
        segment_cursor(2, 5, 64, 6, 100),
        Some(600),
    );
    let reference = |generation, start_offset| SegmentReference {
        generation,
        start_offset,
        position: 0,
        length: 64,
    };

    assert_eq!(segments.cursor_first_timestamp(reference(3, 9)), Some(200));
    assert_eq!(segments.cursor_first_timestamp(reference(2, 5)), Some(100));
    for (generation, start_offset) in [(3, 5), (2, 9), (0, 0), (0, 1), (1, 0), (1, 1)] {
        assert_eq!(
            segments.cursor_first_timestamp(reference(generation, start_offset)),
            None,
            "generation {generation}, start offset {start_offset}"
        );
    }
}

/// Recovery replays a roll it already applied, so a roll at the start of
/// the tail segment is a replay. Any other rewind is refused.
#[test]
fn given_a_roll_when_reserving_it_against_the_tail_should_accept_only_its_own_boundaries() {
    let filled = segment_state(
        segment_cursor(1, 10, 4096, 20, 0),
        segment_cursor(1, 10, 4096, 20, 0),
        None,
    );
    let empty = segment_state(
        segment_cursor(1, 20, 0, 20, 0),
        segment_cursor(1, 20, 0, 20, 0),
        None,
    );

    let mut replayed = filled;
    replayed.reserve_roll_at(10).unwrap();
    assert_eq!(replayed, filled);
    let mut rolled = filled;
    rolled.reserve_roll_at(20).unwrap();
    assert_eq!(rolled.tail, segment_cursor(2, 20, 0, 20, 0));
    assert_eq!(rolled.next_generation, 3);
    let mut already_open = empty;
    already_open.reserve_roll_at(20).unwrap();
    assert_eq!(already_open, empty);
    for next_offset in [15, 21] {
        let mut refused = filled;
        assert!(
            refused.reserve_roll_at(next_offset).is_err(),
            "{next_offset}"
        );
    }
}

#[test]
fn given_a_body_already_in_a_segment_when_replaying_it_should_extend_the_tail_or_open_the_next_segment()
 {
    let filled = segment_state(
        segment_cursor(1, 10, 100, 12, 7),
        segment_cursor(1, 10, 100, 12, 7),
        Some(600),
    );
    let empty = segment_state(
        segment_cursor(1, 10, 0, 10, 0),
        segment_cursor(1, 10, 0, 10, 0),
        Some(600),
    );
    let reference = |generation, start_offset, position| SegmentReference {
        generation,
        start_offset,
        position,
        length: 50,
    };
    let replay = |mut segments: SegmentState, reference| {
        segments
            .replay_reference(reference, 13, 99, false, false)
            .map(|()| segments.tail)
    };

    assert_eq!(
        replay(filled, reference(1, 10, 100)).unwrap(),
        segment_cursor(1, 10, 150, 13, 7)
    );
    assert_eq!(
        replay(empty, reference(1, 10, 0)).unwrap(),
        segment_cursor(1, 10, 50, 13, 99)
    );
    assert_eq!(
        replay(filled, reference(2, 12, 0)).unwrap(),
        segment_cursor(2, 12, 50, 13, 99)
    );
    for (label, reference) in [
        ("a gap inside the tail", reference(1, 10, 90)),
        ("a segment past the next offset", reference(2, 13, 0)),
        ("the next segment past its start", reference(2, 12, 5)),
    ] {
        assert!(replay(filled, reference).is_err(), "{label}");
    }
}

/// The age roll measures from the first batch of a segment. An empty
/// tail has none, so its first batch opens it rather than rolling past it.
#[test]
fn given_an_empty_tail_when_reserving_a_batch_past_the_age_bound_should_open_the_tail_with_it() {
    let empty = segment_state(
        segment_cursor(1, 10, 0, 10, 0),
        segment_cursor(1, 10, 0, 10, 0),
        Some(600),
    );
    let prepare = timed_segment_prepare(1, 0, 10, BATCH_HEADER_SIZE + 64, 1_000);
    let mut segments = empty;

    let (reference, next_offset) = segments
        .reserve(prepare.header(), prepare.as_slice())
        .unwrap();

    assert_eq!(
        reference,
        Some(SegmentReference {
            generation: 1,
            start_offset: 10,
            position: 0,
            length: (BATCH_HEADER_SIZE + 64) as u64,
        })
    );
    assert_eq!(next_offset, Some(11));
    assert_eq!(segments.tail.position.first_timestamp, 1_000);
    assert_eq!(segments.next_generation, empty.next_generation);
}

/// Each refused batch breaks one bound, and every other bound holds.
#[test]
fn given_a_batch_without_messages_or_of_another_length_when_decoding_should_refuse_it() {
    const BLOB_BYTES: usize = 64;
    let whole = |count, extra| {
        let mut prepare =
            vec![0; size_of::<PrepareHeader>() + BATCH_HEADER_SIZE + BLOB_BYTES + extra];
        BatchHeader::new(42, 0, (BATCH_HEADER_SIZE + BLOB_BYTES) as u64, count)
            .encode_into(&mut prepare[size_of::<PrepareHeader>()..]);
        prepare
    };
    let placed = |count, extra| {
        let blob = [7; BLOB_BYTES];
        let batch = BatchHeader::new(42, 0, (BATCH_HEADER_SIZE + BLOB_BYTES) as u64, count);
        let mut prepare = vec![0; size_of::<PrepareHeader>() + PLACED_BATCH_SIZE + extra];
        PlacedBatch::new(batch, Placement::of(1, 0, &blob, 0))
            .encode_into(&mut prepare[size_of::<PrepareHeader>()..]);
        prepare
    };

    for prepare in [whole(1, 0), placed(1, 0)] {
        assert_eq!(segments::decode_batch(&prepare).unwrap().message_count, 1);
    }
    for (label, prepare) in [
        ("batch without messages", whole(0, 0)),
        ("batch shorter than its body", whole(1, 1)),
        ("placed batch without messages", placed(0, 0)),
        ("placed batch with trailing bytes", placed(1, 1)),
    ] {
        assert!(segments::decode_batch(&prepare).is_err(), "{label}");
    }
}

async fn open_journal(directory: &Path, sparse: bool) -> io::Result<PartitionPrepareJournal> {
    PartitionPrepareJournal::open_with_options(
        directory,
        42,
        7,
        DiskStorage,
        WalOpenOptions {
            sparse,
            ..WalOpenOptions::default()
        },
    )
    .await
}

#[compio::test]
async fn given_a_wal_when_opened_and_reopened_should_report_whether_a_frontier_was_published() {
    let directory = tempdir().unwrap();
    let has_frontier = || PartitionPrepareJournal::has_published_frontier(directory.path());
    assert!(!has_frontier().await.unwrap());
    let journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
        .await
        .unwrap();
    assert!(!journal.recovered_frontier());
    drop(journal);

    assert!(has_frontier().await.unwrap());
    let journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
        .await
        .unwrap();
    assert!(journal.recovered_frontier());
}

/// Each checkpoint writes the kept records into the next generation. The
/// checkpoint keeps its own record, one block.
#[compio::test]
async fn given_checkpoints_when_reading_the_frontier_bytes_should_name_the_newest_data_file_and_its_length()
 {
    let directory = tempdir().unwrap();
    let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
        .await
        .unwrap();
    assert_eq!(journal.state.generation, 0);
    let first = prepare(1, 0);
    let second = prepare(2, first.header().checksum);
    journal.append(first.into_frozen()).await.unwrap();
    journal.checkpoint(1).await.unwrap();
    journal.append(second.into_frozen()).await.unwrap();
    journal.checkpoint(2).await.unwrap();
    assert_eq!(journal.state.generation, 2);

    let frontier = std::fs::read(directory.path().join(FRONTIER_FILE_NAME)).unwrap();
    assert_eq!(
        PartitionPrepareJournal::published_data_file(directory.path(), &frontier),
        Some((directory.path().join("prepares-2.wal"), 4096))
    );
    assert_eq!(
        PartitionPrepareJournal::published_segment_tail(&frontier),
        None
    );
    assert_eq!(
        PartitionPrepareJournal::published_data_file(directory.path(), &[0; FRONTIER_BYTES]),
        None
    );
}

#[compio::test]
async fn given_segment_storage_when_reading_the_frontier_bytes_should_name_the_published_tail() {
    const BODY_BYTES: usize = BATCH_HEADER_SIZE + 64;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), 1024 * 1024, None)
        .await
        .unwrap();
    journal
        .append(segment_prepare(1, 0, 0, BODY_BYTES).into_frozen())
        .await
        .unwrap();

    let frontier = std::fs::read(directory.join(FRONTIER_FILE_NAME)).unwrap();
    assert_eq!(
        PartitionPrepareJournal::published_segment_tail(&frontier),
        Some(SegmentPosition {
            start_offset: 0,
            length: BODY_BYTES as u64,
            next_offset: 1,
            first_timestamp: 0,
        })
    );
}

/// An inline record pads the whole prepare. A message body in a segment
/// leaves a record of the header and its reference, one block.
#[compio::test]
async fn given_a_storage_mode_when_measuring_an_append_should_move_only_message_bodies_to_segments()
{
    const FRAME_BYTES: usize = 256 + 8192;
    // 32 + 8448 bytes round up to three blocks.
    const INLINE_BYTES: usize = 12_288;
    let partition = tempdir().unwrap();
    let mut journal = PartitionPrepareJournal::open(&partition.path().join("prepares-7"), 42, 7)
        .await
        .unwrap();
    assert_eq!(
        journal
            .append_lengths(Operation::SendMessages, FRAME_BYTES)
            .unwrap(),
        (INLINE_BYTES, 0)
    );

    journal
        .enable_segment_storage(SegmentPosition::default(), 1024 * 1024, None)
        .await
        .unwrap();

    assert_eq!(
        journal
            .append_lengths(Operation::SendMessages, FRAME_BYTES)
            .unwrap(),
        (4096, 8192)
    );
    assert_eq!(
        journal
            .append_lengths(Operation::RollSegment, FRAME_BYTES)
            .unwrap(),
        (INLINE_BYTES, 0)
    );
}

#[compio::test]
async fn given_a_tail_when_discarding_from_an_op_should_drop_exactly_the_ops_from_it() {
    let directory = tempdir().unwrap();
    let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
        .await
        .unwrap();
    let mut parent = 0;
    for op in 1..=3 {
        let entry = prepare(op, parent);
        parent = entry.header().checksum;
        journal.append(entry.into_frozen()).await.unwrap();
    }

    journal.discard_unacknowledged_tail(4).await.unwrap();
    assert_eq!((journal.head(), journal.state.generation), (3, 0));
    journal.discard_unacknowledged_tail(2).await.unwrap();
    assert_eq!(journal.head(), 1);
    assert_eq!(journal.prepares().await.unwrap().len(), 1);
}

/// Each refused prepare breaks one identity rule, and every other rule
/// holds. A zero checksum skips its check.
#[compio::test]
async fn given_one_broken_identity_rule_when_installing_a_checkpoint_prepare_should_refuse_it() {
    #[expect(
        clippy::type_complexity,
        reason = "a table of named edits reads best with the closure type in line"
    )]
    let rows: [(&str, fn(&mut PrepareHeader), bool); 7] = [
        ("intact", |_| {}, true),
        ("zero checksum", |header| header.checksum = 0, true),
        (
            "not a prepare",
            |header| {
                header.command = Command::Reserved;
                header.checksum = header.identity_checksum();
            },
            false,
        ),
        (
            "another group",
            |header| {
                header.group = 43;
                header.checksum = header.identity_checksum();
            },
            false,
        ),
        ("wrong checksum", |header| header.checksum ^= 1, false),
        (
            "size other than the prepare",
            |header| {
                header.size += 1;
                header.checksum = header.identity_checksum();
            },
            false,
        ),
        (
            "wrong body checksum",
            |header| {
                header.checksum_body ^= 1;
                header.checksum = header.identity_checksum();
            },
            false,
        ),
    ];
    for (label, edit, accepted) in rows {
        let directory = tempdir().unwrap();
        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        let mut bytes = Owned::<4096>::copy_from_slice(prepare(5, 0).as_slice());
        edit(bytemuck::checked::from_bytes_mut::<PrepareHeader>(
            &mut bytes.as_mut_slice()[..size_of::<PrepareHeader>()],
        ));
        assert_eq!(
            journal
                .reset_with_prepare(Frozen::from(bytes))
                .await
                .is_ok(),
            accepted,
            "{label}"
        );
    }
}

/// A prepare the WAL already holds is skipped, also when one batch repeats
/// it. Another prepare for a held op is a conflict.
#[compio::test]
async fn given_a_prepare_for_a_held_op_when_appending_should_skip_an_exact_repeat_and_refuse_a_conflict()
 {
    let first = prepare(1, 0);
    // Another parent gives the same op another checksum.
    let conflicting = prepare(1, 1);
    let directory = tempdir().unwrap();
    let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
        .await
        .unwrap();
    journal
        .append_batch_buffered(&[first.clone().into_frozen(), first.clone().into_frozen()])
        .await
        .unwrap();
    journal.append(first.clone().into_frozen()).await.unwrap();
    assert_eq!((journal.head(), journal.size_bytes()), (1, 4096));
    assert!(
        journal
            .append(conflicting.clone().into_frozen())
            .await
            .is_err()
    );

    let directory = tempdir().unwrap();
    let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
        .await
        .unwrap();
    assert!(
        journal
            .append_batch_buffered(&[first.into_frozen(), conflicting.into_frozen()])
            .await
            .is_err()
    );
    assert_eq!(journal.head(), 0);

    // A sparse WAL takes a gap, but not a second prepare at its head.
    let directory = tempdir().unwrap();
    let mut sparse = open_journal(directory.path(), true).await.unwrap();
    sparse.append(prepare(2, 0).into_frozen()).await.unwrap();
    assert!(sparse.append(prepare(2, 1).into_frozen()).await.is_err());
    assert_eq!(sparse.head(), 2);
}

/// The smallest capacity holds two prepares of the largest size, which
/// fill it to the byte, and nothing past them.
#[compio::test]
async fn given_the_smallest_capacity_when_appending_the_largest_prepares_should_fit_exactly_two() {
    let directory = tempdir().unwrap();
    let mut journal = PartitionPrepareJournal::open_with_options(
        directory.path(),
        42,
        7,
        DiskStorage,
        WalOpenOptions {
            capacity: PARTITION_WAL_CAPACITY_MIN,
            ..WalOpenOptions::default()
        },
    )
    .await
    .unwrap();
    let first = sized_prepare(1, 0, PREPARE_BYTES_MAX);
    let second = sized_prepare(2, first.header().checksum, PREPARE_BYTES_MAX);
    let third = prepare(3, second.header().checksum);

    journal.append_buffered(first.into_frozen()).await.unwrap();
    journal.append_buffered(second.into_frozen()).await.unwrap();

    assert_eq!(journal.retained_bytes(), PARTITION_WAL_CAPACITY_MIN);
    let Err(refused) = journal.append_buffered(third.into_frozen()).await else {
        panic!("a prepare past the capacity was admitted");
    };
    assert_eq!(refused.kind(), io::ErrorKind::WouldBlock);
}

#[compio::test]
async fn given_a_queued_file_that_is_already_gone_when_cleaning_up_should_drop_it_from_the_queue() {
    let directory = tempdir().unwrap();
    let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
        .await
        .unwrap();
    journal
        .obsolete
        .push_back(directory.path().join("prepares-3.wal"));

    journal.cleanup_obsolete().await;

    assert!(journal.obsolete.is_empty());
}

/// A frontier holds whole slots, at most two, and one of them must verify.
#[compio::test]
async fn given_a_frontier_of_another_size_or_without_an_intact_slot_when_reopening_should_refuse_it()
 {
    #[expect(
        clippy::type_complexity,
        reason = "a table of named edits reads best with the closure type in line"
    )]
    let edits: [(&str, fn(&mut Vec<u8>), &str); 3] = [
        (
            "a third slot",
            |bytes| bytes.extend([0; PARTITION_WAL_BLOCK_SIZE]),
            "unknown partition WAL frontier size",
        ),
        (
            "a partial second slot",
            |bytes| bytes.truncate(PARTITION_WAL_BLOCK_SIZE + 100),
            "unknown partition WAL frontier size",
        ),
        (
            "no slot that verifies",
            |bytes| bytes.fill(0),
            "unreadable partition WAL frontier",
        ),
    ];
    for (label, edit, refusal) in edits {
        let directory = tempdir().unwrap();
        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        journal.append(prepare(1, 0).into_frozen()).await.unwrap();
        drop(journal);
        let path = directory.path().join(FRONTIER_FILE_NAME);
        let mut bytes = std::fs::read(&path).unwrap();
        edit(&mut bytes);
        std::fs::write(&path, &bytes).unwrap();

        let Err(error) = PartitionPrepareJournal::open(directory.path(), 42, 7).await else {
            panic!("{label}: reopened");
        };
        assert_eq!(error.to_string(), refusal, "{label}");
    }
}

/// A frontier of one slot predates the second one. Opening it installs
/// both before anything is published in place.
#[compio::test]
async fn given_a_frontier_of_one_slot_when_reopening_should_install_both_slots() {
    let directory = tempdir().unwrap();
    let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
        .await
        .unwrap();
    journal.append(prepare(1, 0).into_frozen()).await.unwrap();
    drop(journal);
    let path = directory.path().join(FRONTIER_FILE_NAME);
    std::fs::write(&path, published_frontier(directory.path())).unwrap();

    let journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
        .await
        .unwrap();

    assert_eq!(journal.head(), 1);
    assert_eq!(
        std::fs::metadata(&path).unwrap().len(),
        FRONTIER_BYTES as u64
    );
}

/// Each refused certificate names an op whose history differs, and each
/// accepted one matches the history at its op. Op 0 with checksum 0 is
/// the genesis every history starts from.
#[compio::test]
async fn given_a_certificate_when_certifying_should_accept_only_one_that_matches_the_history_at_its_op()
 {
    // The first op names a parent, which anchors the checkpoint at op 0.
    const ANCHOR: u128 = 77;
    let directory = tempdir().unwrap();
    let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
        .await
        .unwrap();
    let first = prepare(1, ANCHOR);
    let second = prepare(2, first.header().checksum);
    let (first_checksum, second_checksum) = (first.header().checksum, second.header().checksum);
    journal.append(first.into_frozen()).await.unwrap();
    journal.append(second.into_frozen()).await.unwrap();

    for (op, checksum, accepted) in [
        (0, 0, true),
        (0, ANCHOR, true),
        (0, 5, false),
        (1, first_checksum, true),
        (1, first_checksum ^ 1, false),
        (2, second_checksum, true),
        (2, second_checksum ^ 1, false),
        (3, 0, false),
    ] {
        assert_eq!(
            journal.certify_log_view(1, op, checksum).await.is_ok(),
            accepted,
            "op {op}, checksum {checksum}"
        );
    }

    // A sparse WAL trusts the other log for an op above its checkpoint,
    // never for one below it.
    let directory = tempdir().unwrap();
    let mut sparse = open_journal(directory.path(), true).await.unwrap();
    sparse.append(prepare(2, 0).into_frozen()).await.unwrap();
    sparse.checkpoint_at(3, 33).await.unwrap();
    assert!(sparse.certify_log_view(1, 5, 0).await.is_ok());
    assert!(sparse.certify_log_view(1, 2, 0).await.is_err());
}

/// Each refused layout breaks one bound, and every other bound holds. A
/// refusal leaves the WAL able to take a valid layout.
#[compio::test]
async fn given_one_broken_bound_when_enabling_segment_storage_should_refuse_it_and_stay_usable() {
    const MAX_SIZE: u64 = 1024 * 1024;
    let backwards = SegmentPosition {
        start_offset: 5,
        length: 1,
        next_offset: 4,
        first_timestamp: 0,
    };
    for (label, initial, max_size, max_age) in [
        ("an empty size bound", SegmentPosition::default(), 0, None),
        (
            "an age bound of zero",
            SegmentPosition::default(),
            MAX_SIZE,
            Some(0),
        ),
        ("offsets that run backwards", backwards, MAX_SIZE, None),
    ] {
        let partition = tempdir().unwrap();
        let mut journal =
            PartitionPrepareJournal::open(&partition.path().join("prepares-7"), 42, 7)
                .await
                .unwrap();
        let Err(refused) = journal
            .enable_segment_storage(initial, max_size, max_age)
            .await
        else {
            panic!("{label}: enabled");
        };
        assert_eq!(
            refused.to_string(),
            "invalid initial segment boundary",
            "{label}"
        );
        journal
            .enable_segment_storage(SegmentPosition::default(), MAX_SIZE, None)
            .await
            .unwrap();
    }

    // An enabled layout takes only its own size again.
    let partition = tempdir().unwrap();
    let mut journal = PartitionPrepareJournal::open(&partition.path().join("prepares-7"), 42, 7)
        .await
        .unwrap();
    for _ in 0..2 {
        journal
            .enable_segment_storage(SegmentPosition::default(), MAX_SIZE, None)
            .await
            .unwrap();
    }
    assert!(
        journal
            .enable_segment_storage(SegmentPosition::default(), 2 * MAX_SIZE, None)
            .await
            .is_err()
    );
}

/// Only an aged layout keeps a first stamp, so a size-only layout holds
/// the same state before and after a reopen.
#[compio::test]
async fn given_a_size_only_layout_when_enabling_with_a_first_stamp_should_drop_it() {
    let partition = tempdir().unwrap();
    std::fs::write(partition.path().join("00000000000000000000.log"), [7; 64]).unwrap();
    let mut journal = PartitionPrepareJournal::open(&partition.path().join("prepares-7"), 42, 7)
        .await
        .unwrap();
    let initial = SegmentPosition {
        start_offset: 0,
        length: 64,
        next_offset: 1,
        first_timestamp: 99,
    };

    journal
        .enable_segment_storage(initial, 1024 * 1024, None)
        .await
        .unwrap();

    assert_eq!(
        journal.segment_checkpoint(),
        Some(SegmentPosition {
            first_timestamp: 0,
            ..initial
        })
    );
}

#[compio::test]
async fn given_the_current_next_offset_when_reanchoring_should_change_nothing() {
    let partition = tempdir().unwrap();
    let mut journal = PartitionPrepareJournal::open(&partition.path().join("prepares-7"), 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), 1024 * 1024, None)
        .await
        .unwrap();

    journal.reanchor_segment_storage(0).await.unwrap();

    assert_eq!(
        journal.segment_checkpoint(),
        Some(SegmentPosition::default())
    );
}

/// Each refused install breaks one rule, and every other rule holds. A
/// refusal leaves the WAL able to take a valid install.
#[compio::test]
async fn given_one_broken_rule_when_installing_a_segment_checkpoint_should_refuse_it_and_stay_usable()
 {
    const MAX_SIZE: u64 = 1024 * 1024;
    const BOUNDARY: &str = "invalid installed segment boundary";
    const IDENTITY: &str = "installed checkpoint prepare identity mismatch";
    let checkpoint = segment_prepare(5, 0, 0, BATCH_HEADER_SIZE + 64);
    let checksum = checkpoint.header().checksum;
    let empty = SegmentPosition::default();
    let backwards = SegmentPosition {
        start_offset: 5,
        length: 1,
        next_offset: 4,
        first_timestamp: 0,
    };
    for (label, op, checksum, initial, max_size, max_age, refusal) in [
        (
            "offsets that run backwards",
            5,
            checksum,
            backwards,
            MAX_SIZE,
            None,
            BOUNDARY,
        ),
        ("an empty size bound", 5, checksum, empty, 0, None, BOUNDARY),
        (
            "an age bound of zero",
            5,
            checksum,
            empty,
            MAX_SIZE,
            Some(0),
            BOUNDARY,
        ),
        (
            "a prepare of another op",
            6,
            checksum,
            empty,
            MAX_SIZE,
            None,
            IDENTITY,
        ),
        (
            "a prepare of another checksum",
            5,
            checksum ^ 1,
            empty,
            MAX_SIZE,
            None,
            IDENTITY,
        ),
    ] {
        let partition = tempdir().unwrap();
        let mut journal =
            PartitionPrepareJournal::open(&partition.path().join("prepares-7"), 42, 7)
                .await
                .unwrap();
        let Err(refused) = journal
            .reset_with_segment_checkpoint(
                op,
                Some(checksum),
                Some(checkpoint.clone().into_frozen()),
                initial,
                max_size,
                max_age,
                SegmentBodies::Whole,
            )
            .await
        else {
            panic!("{label}: installed");
        };
        assert_eq!(refused.to_string(), refusal, "{label}");
        journal
            .reset_with_segment_checkpoint(
                0,
                None,
                None,
                empty,
                MAX_SIZE,
                None,
                SegmentBodies::Whole,
            )
            .await
            .unwrap();
    }

    // A boundary with bytes needs its segment file.
    let partition = tempdir().unwrap();
    let mut journal = PartitionPrepareJournal::open(&partition.path().join("prepares-7"), 42, 7)
        .await
        .unwrap();
    let unwritten = SegmentPosition {
        start_offset: 0,
        length: 4096,
        next_offset: 1,
        first_timestamp: 0,
    };
    let Err(missing) = journal
        .reset_with_segment_checkpoint(
            0,
            None,
            None,
            unwritten,
            MAX_SIZE,
            None,
            SegmentBodies::Whole,
        )
        .await
    else {
        panic!("installed a boundary without its segment");
    };
    assert_eq!(missing.kind(), io::ErrorKind::NotFound);
    journal
        .reset_with_segment_checkpoint(0, None, None, empty, MAX_SIZE, None, SegmentBodies::Whole)
        .await
        .unwrap();
}

/// The published tail segment holds acknowledged bytes, so rolling back
/// to it refuses when its file is gone. An empty tail may have no file.
#[compio::test]
async fn given_a_tail_segment_without_its_file_when_rolling_back_should_refuse_only_one_with_bytes()
{
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), 1024 * 1024, None)
        .await
        .unwrap();
    // A roll on an empty tail writes no body, so the tail has no file.
    journal
        .append(roll_segment_prepare(1, 0).into_frozen())
        .await
        .unwrap();
    journal.truncate_from(1).await.unwrap();
    assert_eq!(journal.head(), 0);

    let first = segment_prepare(1, 0, 0, BATCH_HEADER_SIZE + 64);
    let first_checksum = first.header().checksum;
    journal.append(first.into_frozen()).await.unwrap();
    let tail = journal.state.segment_storage.unwrap().tail;
    journal.segment_files.clear();
    std::fs::remove_file(segment_path(
        &directory,
        tail.generation,
        tail.position.start_offset,
    ))
    .unwrap();

    let Err(refused) = journal.truncate_segment_tail(&BTreeSet::new()).await else {
        panic!("rolled back to a tail whose bytes are gone");
    };
    assert_eq!(refused.kind(), io::ErrorKind::NotFound);
    // The failed rollback may have changed files, so nothing more is
    // written until a reopen verifies them.
    let Err(poisoned) = journal
        .append(segment_prepare(2, first_checksum, 1, BATCH_HEADER_SIZE + 64).into_frozen())
        .await
    else {
        panic!("appended after a failed rollback");
    };
    assert_eq!(
        poisoned.to_string(),
        "partition WAL requires recovery after failed mutation"
    );
}

/// Recovery restores the public name of the published tail segment,
/// unless the tail is full and fully checkpointed: retention may have
/// removed such a sealed segment.
#[compio::test]
async fn given_a_published_tail_without_its_public_name_when_reopening_should_restore_it_unless_retention_may_have_removed_it()
 {
    const BODY_BYTES: usize = 4096;
    const MAX_SIZE: u64 = 2 * BODY_BYTES as u64;
    for (label, appended, checkpoint, restored) in [
        ("a partial checkpointed tail", 1, Some(1), true),
        ("a full tail past the checkpoint", 2, None, true),
        ("a full checkpointed tail", 2, Some(2), false),
    ] {
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let public = partition.path().join("00000000000000000000.log");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        journal
            .enable_segment_storage(SegmentPosition::default(), MAX_SIZE, None)
            .await
            .unwrap();
        let mut parent = 0;
        for op in 1..=appended {
            let entry = segment_prepare(op, parent, op - 1, BODY_BYTES);
            parent = entry.header().checksum;
            journal.append(entry.into_frozen()).await.unwrap();
        }
        if let Some(op) = checkpoint {
            journal.checkpoint(op).await.unwrap();
        }
        drop(journal);
        std::fs::remove_file(&public).unwrap();

        let journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();

        assert_eq!(public.exists(), restored, "{label}");
        assert_eq!(journal.head(), appended, "{label}");
    }
}

/// A partition can create the public name of the next segment before the
/// WAL reaches it. The two must share that inode, and recovery must keep
/// the name of the empty tail.
#[cfg(target_os = "linux")]
#[compio::test]
async fn given_an_empty_public_segment_when_reanchoring_to_it_should_share_its_inode_and_keep_its_name()
 {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let public = partition.path().join("00000000000000000010.log");
    let witness = partition.path().join("witness");
    std::fs::write(&public, []).unwrap();
    std::fs::hard_link(&public, &witness).unwrap();
    let inode = |path: &Path| std::fs::metadata(path).unwrap().ino();
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), 1024 * 1024, None)
        .await
        .unwrap();

    journal.reanchor_segment_storage(10).await.unwrap();
    assert_eq!(inode(&public), inode(&witness));
    drop(journal);
    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();

    assert_eq!(inode(&public), inode(&witness));
    assert_eq!(
        journal
            .segment_checkpoint()
            .map(|position| position.start_offset),
        Some(10)
    );
}

/// Once a publication covers a roll, the WAL keeps only the writer of the
/// active segment open.
#[compio::test]
async fn given_a_published_roll_when_appending_should_keep_only_the_active_segment_open() {
    const BODY_BYTES: usize = 4096;
    let partition = tempdir().unwrap();
    let mut journal = PartitionPrepareJournal::open(&partition.path().join("prepares-7"), 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), BODY_BYTES as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let second = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
    journal.append(first.into_frozen()).await.unwrap();
    journal.append(second.into_frozen()).await.unwrap();

    let tail = journal.state.segment_storage.unwrap().tail;
    assert_eq!(tail.position.start_offset, 1);
    assert_eq!(
        journal.segment_files.keys().copied().collect::<Vec<_>>(),
        [(tail.generation, 1)]
    );
}

/// A reset that installs no prepare leaves no checkpoint record, also
/// after a reset that installed one.
#[compio::test]
async fn given_an_installed_checkpoint_prepare_when_resetting_without_one_should_reopen_at_the_new_checkpoint()
 {
    let directory = tempdir().unwrap();
    let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
        .await
        .unwrap();
    journal
        .reset_with_prepare(prepare(5, 0).into_frozen())
        .await
        .unwrap();
    journal.reset(9, Some(99)).await.unwrap();
    drop(journal);

    let journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
        .await
        .unwrap();

    assert_eq!(
        (
            journal.checkpoint_op(),
            journal.head(),
            journal.checkpoint_checksum()
        ),
        (9, 9, Some(99))
    );
}

/// Write `prepare` at `position` of the data file of `generation`, as a
/// writer that crashed before it published the record leaves it.
fn write_record(
    directory: &Path,
    generation: u64,
    position: u64,
    prepare: &[u8],
    reference: Option<SegmentReference>,
) {
    let length =
        record_length(reference.map_or(prepare.len(), |_| REFERENCED_PREPARE_BYTES)).unwrap();
    let mut record = vec![0; length];
    encode_record_into(prepare, reference, generation, &mut record).unwrap();
    let path = data_path(directory, generation);
    let mut bytes = std::fs::read(&path).unwrap();
    let start = usize::try_from(position).unwrap();
    bytes.resize(bytes.len().max(start + length), 0);
    bytes[start..start + length].copy_from_slice(&record);
    std::fs::write(&path, bytes).unwrap();
}

/// Rewrite the newest verifying frontier slot with `edit` applied, under
/// its own sequence.
fn edit_newest_frontier_slot(directory: &Path, edit: impl FnOnce(&mut JournalState)) {
    let path = directory.join(FRONTIER_FILE_NAME);
    let mut bytes = std::fs::read(&path).unwrap();
    let (offset, mut state, sequence) = bytes
        .chunks(PARTITION_WAL_BLOCK_SIZE)
        .enumerate()
        .filter_map(|(index, slot)| {
            JournalState::decode(slot)
                .ok()
                .map(|(state, sequence)| (index * PARTITION_WAL_BLOCK_SIZE, state, sequence))
        })
        .max_by_key(|(_, _, sequence)| *sequence)
        .unwrap();
    edit(&mut state);
    bytes[offset..offset + PARTITION_WAL_BLOCK_SIZE]
        .copy_from_slice(state.encode(sequence).as_slice());
    std::fs::write(&path, bytes).unwrap();
}

/// Past an intact frontier a record is kept only when it extends the
/// chain: the next op with the head as its parent, or in a sparse WAL any
/// op above the head. Anything else is a write the crash cut short.
#[compio::test]
async fn given_one_unpublished_record_when_reopening_should_keep_it_only_when_it_extends_the_chain()
{
    let first = prepare(1, 0);
    let first_checksum = first.header().checksum;
    for (label, sparse, record, kept) in [
        ("the next op", false, prepare(2, first_checksum), true),
        ("a gap", false, prepare(3, first_checksum), false),
        (
            "another parent",
            false,
            prepare(2, first_checksum ^ 1),
            false,
        ),
        (
            "a gap in a sparse WAL",
            true,
            prepare(3, first_checksum),
            true,
        ),
        (
            "the head op again in a sparse WAL",
            true,
            prepare(1, 1),
            false,
        ),
    ] {
        let directory = tempdir().unwrap();
        let mut journal = open_journal(directory.path(), sparse).await.unwrap();
        journal.append(first.clone().into_frozen()).await.unwrap();
        drop(journal);
        write_record(directory.path(), 0, 4096, record.as_slice(), None);

        let journal = open_journal(directory.path(), sparse).await.unwrap();

        let expected = if kept { &record } else { &first };
        let recovered = journal.prepares().await.unwrap();
        assert_eq!(
            recovered.last().map(Message::as_slice),
            Some(expected.as_slice()),
            "{label}"
        );
    }
}

/// A kept body must sit where the published segment tail puts it. One
/// that names another segment generation is not the write this WAL made.
#[compio::test]
async fn given_an_unpublished_record_whose_body_names_another_segment_when_reopening_should_drop_it()
 {
    const BODY_BYTES: usize = BATCH_HEADER_SIZE + 64;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), 1024 * 1024, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let second = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
    journal.append(first.into_frozen()).await.unwrap();
    journal
        .append_buffered(second.clone().into_frozen())
        .await
        .unwrap();
    let (_, written) = journal.written_segment_references(2).next().unwrap();
    let position = journal.state.length - 4096;
    let generation = journal.state.generation;
    drop(journal);
    // The same bytes under another generation, so only the name differs.
    let foreign = SegmentReference {
        generation: written.generation + 5,
        ..written
    };
    std::fs::copy(written.path(&directory), foreign.path(&directory)).unwrap();
    write_record(
        &directory,
        generation,
        position,
        second.as_slice(),
        Some(foreign),
    );

    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();

    assert_eq!(journal.head(), 1);
}

/// An inline record kept past the frontier does not take away the
/// segment references the published records need.
#[compio::test]
async fn given_an_unpublished_inline_record_after_referenced_ones_when_reopening_should_still_read_them()
 {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), 1024 * 1024, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BATCH_HEADER_SIZE + 64);
    let roll = roll_segment_prepare(2, first.header().checksum);
    journal.append(first.into_frozen()).await.unwrap();
    journal.append_buffered(roll.into_frozen()).await.unwrap();
    drop(journal);

    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();

    assert_eq!(journal.head(), 2);
    assert_eq!(journal.prepares().await.unwrap().len(), 2);
}

/// The published prefix verifies in full. Each history breaks one chain
/// rule under a frontier that agrees with it, and the open refuses it.
#[compio::test]
async fn given_a_published_record_that_breaks_the_chain_when_reopening_should_refuse_the_history() {
    let first = prepare(1, 0);
    let first_checksum = first.header().checksum;
    for (label, sparse, second, replacement) in [
        (
            "another parent",
            false,
            prepare(2, first_checksum),
            prepare(2, first_checksum ^ 1),
        ),
        (
            "the previous op again in a sparse WAL",
            true,
            prepare(3, first_checksum),
            prepare(1, 1),
        ),
    ] {
        let directory = tempdir().unwrap();
        let mut journal = open_journal(directory.path(), sparse).await.unwrap();
        journal.append(first.clone().into_frozen()).await.unwrap();
        journal.append(second.into_frozen()).await.unwrap();
        drop(journal);
        write_record(directory.path(), 0, 4096, replacement.as_slice(), None);
        edit_newest_frontier_slot(directory.path(), |state| {
            state.head = replacement.header().op;
            state.head_checksum = replacement.header().checksum;
        });

        let reopened = open_journal(directory.path(), sparse).await;

        let Err(refused) = reopened else {
            panic!("{label}: reopened");
        };
        assert_eq!(
            refused.to_string(),
            "partition WAL prepare chain is broken",
            "{label}"
        );
    }
}

/// A clear flag rules out segment references only in the published prefix.
#[compio::test]
async fn given_a_frontier_without_segment_references_when_reopening_a_referenced_record_should_refuse_it()
 {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), 1024 * 1024, None)
        .await
        .unwrap();
    journal
        .append(segment_prepare(1, 0, 0, BATCH_HEADER_SIZE + 64).into_frozen())
        .await
        .unwrap();
    drop(journal);
    edit_newest_frontier_slot(&directory, |state| {
        state.segment_references = false;
        state.segment_storage = None;
    });

    let Err(refused) = PartitionPrepareJournal::open(&directory, 42, 7).await else {
        panic!("reopened");
    };
    assert_eq!(
        refused.to_string(),
        "partition WAL frontier forbids segment references in the published prefix"
    );
}

/// A referenced prepare is read back from its segment, so its header
/// checksum is checked there. Zero means unsealed and skips the check. The
/// stored header changes on disk after a valid append, as damage does.
#[compio::test]
async fn given_a_referenced_prepare_when_reading_it_back_should_check_a_nonzero_header_checksum() {
    for (label, edit, refusal) in [
        ("sealed", None, None),
        ("unsealed", Some(0), None),
        (
            "damaged",
            Some(1),
            Some("referenced segment prepare checksum mismatch"),
        ),
    ] {
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        journal
            .enable_segment_storage(SegmentPosition::default(), 1024 * 1024, None)
            .await
            .unwrap();
        let sealed = segment_prepare(1, 0, 0, BATCH_HEADER_SIZE + 64);
        journal.append(sealed.clone().into_frozen()).await.unwrap();
        if let Some(edit) = edit {
            let mut stored = Owned::<4096>::copy_from_slice(sealed.as_slice());
            let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
                &mut stored.as_mut_slice()[..size_of::<PrepareHeader>()],
            );
            if edit == 0 {
                header.checksum = 0;
            } else {
                header.checksum ^= edit;
            }
            let record = journal.entries[&1];
            write_record(
                &directory,
                journal.state.generation,
                record.position,
                stored.as_slice(),
                record.reference,
            );
        }

        let refused = journal
            .prepares()
            .await
            .err()
            .map(|error| error.to_string());
        assert_eq!(refused.as_deref(), refusal, "{label}");
    }
}

/// The repair of a lost publication is one publication into the damaged
/// slot. Its barriers already covered the records it adopts, and the
/// intact slot keeps the publication it holds.
#[compio::test]
async fn given_a_lost_publication_when_reopening_should_repair_only_the_damaged_slot() {
    let directory = tempdir().unwrap();
    let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
        .await
        .unwrap();
    let first = prepare(1, 0);
    let second = prepare(2, first.header().checksum);
    journal.append(first.into_frozen()).await.unwrap();
    journal.append(second.into_frozen()).await.unwrap();
    let newest = usize::try_from(frontier_offset(journal.frontier_sequence)).unwrap();
    let intact = usize::try_from(frontier_offset(journal.frontier_sequence + 1)).unwrap();
    drop(journal);
    let path = directory.path().join(FRONTIER_FILE_NAME);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[newest..newest + PARTITION_WAL_BLOCK_SIZE].fill(0);
    std::fs::write(&path, &bytes).unwrap();
    let intact_slot = bytes[intact..intact + PARTITION_WAL_BLOCK_SIZE].to_vec();

    let journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
        .await
        .unwrap();

    assert_eq!(journal.head(), 2);
    let repaired = std::fs::read(&path).unwrap();
    assert_eq!(
        &repaired[intact..intact + PARTITION_WAL_BLOCK_SIZE],
        intact_slot.as_slice()
    );
    assert!(JournalState::decode(&repaired[newest..newest + PARTITION_WAL_BLOCK_SIZE]).is_ok());
}

/// Under an intact frontier every published byte was synced before its
/// publication, so an open adds no barrier. An open that installs or
/// repairs a slot cannot vouch for that and syncs the data file and the
/// WAL directory. Installing the second slot syncs the directory once
/// more. A repaired slot is written only after that data file sync, so a
/// crash never leaves a frontier that names bytes the disk does not hold.
#[compio::test]
async fn given_an_intact_a_one_slot_or_a_damaged_frontier_when_reopening_should_sync_the_wal_directory_only_when_it_installs_or_repairs_a_slot()
 {
    #[expect(
        clippy::type_complexity,
        reason = "a table of named edits reads best with the closure type in line"
    )]
    let edits: [(&str, fn(&Path), usize, bool); 3] = [
        ("an intact frontier", |_| {}, 0, false),
        (
            "a frontier of one slot",
            |directory| {
                std::fs::write(
                    directory.join(FRONTIER_FILE_NAME),
                    published_frontier(directory),
                )
                .unwrap();
            },
            2,
            false,
        ),
        (
            "a damaged newest slot",
            |directory| {
                let path = directory.join(FRONTIER_FILE_NAME);
                let newest = published_frontier(directory);
                let mut bytes = std::fs::read(&path).unwrap();
                for slot in bytes.chunks_mut(PARTITION_WAL_BLOCK_SIZE) {
                    if *slot == *newest {
                        slot.fill(0);
                    }
                }
                std::fs::write(&path, bytes).unwrap();
            },
            1,
            true,
        ),
    ];
    for (label, edit, syncs, repairs) in edits {
        let directory = tempdir().unwrap();
        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        let first = prepare(1, 0);
        let second = prepare(2, first.header().checksum);
        journal.append(first.into_frozen()).await.unwrap();
        journal.append(second.into_frozen()).await.unwrap();
        drop(journal);
        edit(directory.path());

        let storage = FaultyStorage::default();
        let journal =
            PartitionPrepareJournal::open_with_storage(directory.path(), 42, 7, storage.clone())
                .await
                .unwrap();

        assert_eq!(journal.head(), 2, "{label}");
        assert_eq!(
            *storage.synced_directories.borrow(),
            vec![directory.path().to_path_buf(); syncs],
            "{label}"
        );
        let steps = storage.file_steps.borrow();
        let position = |file: &Path, step| {
            steps
                .iter()
                .position(|(done_file, done)| done_file == file && *done == step)
        };
        let data_synced = position(&data_path(directory.path(), 0), FileStep::Sync);
        let slot_written = position(
            &directory.path().join(FRONTIER_FILE_NAME),
            FileStep::AlignedWrite,
        );
        assert_eq!(data_synced.is_some(), syncs > 0, "{label}: {steps:?}");
        assert_eq!(slot_written.is_some(), repairs, "{label}: {steps:?}");
        if let Some(slot_written) = slot_written {
            assert!(
                data_synced.is_some_and(|data_synced| data_synced < slot_written),
                "{label}: {steps:?}"
            );
        }
    }
}

/// A lost publication adopts the whole data file, which the protocol
/// bounds at the largest capacity. A file of exactly that size is walked,
/// and one past it is refused before the walk.
#[compio::test]
async fn given_a_lost_publication_when_the_data_file_reaches_the_largest_capacity_should_walk_it_and_refuse_one_past_it()
 {
    for (length, refusal) in [
        (
            PARTITION_WAL_CAPACITY_MAX,
            "partition WAL record length is out of range",
        ),
        (
            PARTITION_WAL_CAPACITY_MAX + PARTITION_WAL_BLOCK_SIZE as u64,
            "partition WAL recovered tail exceeds its bounds",
        ),
    ] {
        let directory = tempdir().unwrap();
        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        let first = prepare(1, 0);
        let second = prepare(2, first.header().checksum);
        journal.append(first.into_frozen()).await.unwrap();
        journal.append(second.into_frozen()).await.unwrap();
        let newest = usize::try_from(frontier_offset(journal.frontier_sequence)).unwrap();
        drop(journal);
        let path = directory.path().join(FRONTIER_FILE_NAME);
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[newest..newest + PARTITION_WAL_BLOCK_SIZE].fill(0);
        std::fs::write(&path, &bytes).unwrap();
        // Sparse, so the zeros past the records take no space.
        std::fs::OpenOptions::new()
            .write(true)
            .open(data_path(directory.path(), 0))
            .unwrap()
            .set_len(length)
            .unwrap();

        let Err(refused) = PartitionPrepareJournal::open(directory.path(), 42, 7).await else {
            panic!("{length}: reopened");
        };
        assert_eq!(refused.to_string(), refusal, "{length}");
    }
}

#[compio::test]
async fn invalid_installed_empty_boundary_preserves_public_bytes_and_can_be_retried() {
    const BODY_BYTES: usize = 4096;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let prepare = segment_prepare(1, 0, 0, BODY_BYTES);
    write_segment(partition.path(), 0, 0, &prepare).await;
    let public = partition.path().join("00000000000000000000.log");
    let body = std::fs::read(&public).unwrap();
    let frontier = std::fs::read(directory.join("frontier")).unwrap();
    assert!(
        journal
            .reset_with_segment_checkpoint(
                1,
                Some(prepare.header().checksum),
                Some(prepare.clone().into_frozen()),
                SegmentPosition::default(),
                BODY_BYTES as u64,
                None,
                SegmentBodies::Whole,
            )
            .await
            .is_err()
    );
    assert!(!journal.poisoned);
    assert_eq!(journal.head(), 0);
    assert_eq!(std::fs::read(&public).unwrap(), body);
    assert_eq!(std::fs::read(directory.join("frontier")).unwrap(), frontier);
    let initial = SegmentPosition {
        start_offset: 0,
        length: BODY_BYTES as u64,
        next_offset: 1,
        first_timestamp: 0,
    };
    journal
        .reset_with_segment_checkpoint(
            1,
            Some(prepare.header().checksum),
            Some(prepare.into_frozen()),
            initial,
            BODY_BYTES as u64,
            None,
            SegmentBodies::Whole,
        )
        .await
        .unwrap();
    assert_eq!(journal.segment_checkpoint(), Some(initial));
    assert_eq!(std::fs::read(public).unwrap(), body);
}

#[compio::test]
async fn inline_migration_refuses_offset_gaps_before_modifying_history() {
    const BODY_BYTES: usize = 4096;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let second = segment_prepare(2, first.header().checksum, 2, BODY_BYTES);
    journal
        .append_batch_buffered(&[first.into_frozen(), second.into_frozen()])
        .await
        .unwrap();
    journal.sync().await.unwrap();
    let frontier = std::fs::read(directory.join("frontier")).unwrap();
    let wal = std::fs::read(data_path(&directory, journal.state.generation)).unwrap();
    assert!(
        journal
            .enable_segment_storage(SegmentPosition::default(), BODY_BYTES as u64, None)
            .await
            .is_err()
    );
    assert!(!journal.poisoned);
    assert!(journal.segment_checkpoint().is_none());
    assert_eq!(std::fs::read(directory.join("frontier")).unwrap(), frontier);
    assert_eq!(
        std::fs::read(data_path(&directory, journal.state.generation)).unwrap(),
        wal
    );
    assert!(!partition.path().join("00000000000000000000.log").exists());
    drop(journal);
    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(journal.prepares().await.unwrap().len(), 2);
}

#[compio::test]
async fn non_message_prepares_do_not_rewrite_the_owned_wal_on_reopen() {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(
            SegmentPosition::default(),
            PARTITION_WAL_BLOCK_SIZE as u64,
            None,
        )
        .await
        .unwrap();
    let offset = prepare(1, 0).transmute_header(|original, header: &mut PrepareHeader| {
        *header = original;
        header.operation = Operation::StoreConsumerOffset;
        header.checksum = header.identity_checksum();
    });
    journal.append(offset.clone().into_frozen()).await.unwrap();
    let generation = journal.state.generation;
    let frontier = std::fs::read(directory.join("frontier")).unwrap();
    for _ in 0..2 {
        drop(journal);
        journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        assert_eq!(journal.state.generation, generation);
        assert_eq!(std::fs::read(directory.join("frontier")).unwrap(), frontier);
        assert_eq!(
            journal.prepares().await.unwrap()[0].as_slice(),
            offset.as_slice()
        );
    }
}

#[compio::test]
async fn owned_segments_refuse_invalid_boundaries_and_preserve_recoverable_history() {
    const BODY_BYTES: usize = 4096;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), BODY_BYTES as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let second = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
    journal
        .append_batch_buffered(&[first.into_frozen(), second.into_frozen()])
        .await
        .unwrap();
    journal.sync().await.unwrap();
    let frontier = std::fs::read(directory.join("frontier")).unwrap();
    let mut invalid_state = journal.state;
    invalid_state
        .segment_storage
        .as_mut()
        .unwrap()
        .checkpoint
        .position
        .next_offset = 3;
    assert!(journal.publish(invalid_state).await.is_err());
    assert_eq!(std::fs::read(directory.join("frontier")).unwrap(), frontier);
    journal.checkpoint(2).await.unwrap();
    drop(journal);
    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(
        journal.segment_checkpoint(),
        Some(SegmentPosition {
            start_offset: 1,
            length: BODY_BYTES as u64,
            next_offset: 2,
            first_timestamp: 0,
        })
    );
    assert_eq!(journal.prepares().await.unwrap().len(), 1);
}

#[compio::test]
async fn malformed_durable_segment_boundaries_are_refused_on_reopen() {
    for invalid in [
        "zero size",
        "tail generation",
        "checkpoint generation",
        "tail ordering",
        "empty tail bytes",
        "empty tail offsets",
        "checkpoint ordering",
        "empty checkpoint bytes",
        "empty checkpoint offsets",
        "rewound tail",
    ] {
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        journal
            .enable_segment_storage(
                SegmentPosition::default(),
                PARTITION_WAL_BLOCK_SIZE as u64,
                None,
            )
            .await
            .unwrap();
        let mut state = journal.state;
        let segments = state.segment_storage.as_mut().unwrap();
        match invalid {
            "zero size" => segments.max_size = 0,
            "tail generation" => segments.tail.generation = segments.next_generation,
            "checkpoint generation" => {
                segments.checkpoint.generation = segments.next_generation;
            }
            "tail ordering" => segments.tail.position.start_offset = 1,
            "empty tail bytes" => segments.tail.position.next_offset = 1,
            "empty tail offsets" => segments.tail.position.length = 1,
            "checkpoint ordering" => segments.checkpoint.position.start_offset = 1,
            "empty checkpoint bytes" => segments.checkpoint.position.next_offset = 1,
            "empty checkpoint offsets" => segments.checkpoint.position.length = 1,
            "rewound tail" => {
                segments.checkpoint.position = SegmentPosition {
                    length: 1,
                    next_offset: 1,
                    ..Default::default()
                }
            }
            _ => unreachable!(),
        }
        let encoded = state.encode(1);
        assert!(
            JournalState::decode(encoded.as_slice()).is_err(),
            "{invalid}"
        );
        std::fs::write(directory.join("frontier"), encoded.as_slice()).unwrap();
        drop(journal);
        let error = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .err()
            .expect(invalid);
        assert_eq!(
            error.kind(),
            io::ErrorKind::InvalidData,
            "{invalid}: {error}"
        );
    }
}

#[compio::test]
async fn a_segment_candidate_below_the_checkpoint_cannot_rewind_its_boundary() {
    const BODY_BYTES: usize = 4096;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), (4 * BODY_BYTES) as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let second = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
    journal.append(first.into_frozen()).await.unwrap();
    journal.append(second.into_frozen()).await.unwrap();
    journal.checkpoint(1).await.unwrap();
    let checkpoint = journal.state.segment_storage.unwrap().checkpoint;
    assert_eq!(journal.segment_boundary(2).unwrap().position.next_offset, 2);
    journal.entries.get_mut(&2).unwrap().next_offset = Some(0);
    assert_eq!(journal.segment_boundary(2), Some(checkpoint));
}

/// The boundary through a roll is the empty segment the roll opened, under
/// the generation of the body that lands in it, or of the tail while the
/// tail is that segment. A roll below the checkpoint offsets falls back to
/// the checkpoint.
#[compio::test]
async fn given_a_roll_when_taking_the_segment_boundary_through_it_should_name_the_segment_it_opened()
 {
    const BODY_BYTES: usize = 4096;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), (4 * BODY_BYTES) as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let first_roll = roll_segment_prepare(2, first.header().checksum);
    let second = segment_prepare(3, first_roll.header().checksum, 1, BODY_BYTES);
    let second_roll = roll_segment_prepare(4, second.header().checksum);
    let third = segment_prepare(5, second_roll.header().checksum, 2, BODY_BYTES);
    journal
        .append_batch_buffered(&[
            first.into_frozen(),
            first_roll.into_frozen(),
            second.into_frozen(),
            second_roll.into_frozen(),
        ])
        .await
        .unwrap();
    journal.sync().await.unwrap();
    // The initial segment is generation 0 and each roll allocates the
    // next one: offset 1 opens generation 1 and offset 2 generation 2.
    let empty = |generation, offset| SegmentCursor {
        generation,
        position: SegmentPosition {
            start_offset: offset,
            length: 0,
            next_offset: offset,
            first_timestamp: 0,
        },
        placed: false,
    };

    assert_eq!(journal.segment_boundary(2), Some(empty(1, 1)));
    assert_eq!(journal.segment_boundary(4), Some(empty(2, 2)));
    journal.append(third.into_frozen()).await.unwrap();
    assert_eq!(journal.segment_boundary(2), Some(empty(1, 1)));
    journal.checkpoint(1).await.unwrap();
    assert_eq!(
        journal.segment_checkpoint().unwrap().next_offset,
        1,
        "the first roll sits at the checkpoint offset"
    );
    assert_eq!(journal.segment_boundary(2), Some(empty(1, 1)));
    let published = journal.state;
    let above = {
        let segments = journal.state.segment_storage.as_mut().unwrap();
        segments.checkpoint.position.next_offset = 2;
        segments.checkpoint
    };
    assert_eq!(
        journal.segment_boundary(2),
        Some(above),
        "the first roll sits one offset below the checkpoint"
    );
    journal.state = published;

    // Recovery does not replay the roll at the checkpoint, so only a
    // checkpoint at the segment it opened lets the next body extend it.
    journal.checkpoint(2).await.unwrap();
    drop(journal);
    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(journal.segment_checkpoint(), Some(empty(1, 1).position));
    assert_eq!(journal.prepares().await.unwrap().len(), 4);
}

/// The bodies an enable finds in its initial segment are inside its
/// checkpoint wherever they sit, so recovery must not reserve them again.
#[compio::test]
async fn given_two_bodies_inside_the_initial_segment_when_reopening_should_keep_both_in_its_checkpoint()
 {
    const EXISTING_GENERATION: u64 = 41;
    const BODY_BYTES: usize = 4096;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let second = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
    let mut bodies = first.as_slice()[size_of::<PrepareHeader>()..].to_vec();
    bodies.extend_from_slice(&second.as_slice()[size_of::<PrepareHeader>()..]);
    std::fs::write(partition.path().join("00000000000000000000.log"), bodies).unwrap();
    let reference = |position| {
        Some(SegmentReference {
            generation: EXISTING_GENERATION,
            start_offset: 0,
            position,
            length: BODY_BYTES as u64,
        })
    };
    let references = [reference(0), reference(BODY_BYTES as u64)];
    journal
        .append_batch_referenced_buffered(
            &[first.clone().into_frozen(), second.clone().into_frozen()],
            &references,
        )
        .await
        .unwrap();
    journal.sync().await.unwrap();
    // The second body ends exactly where the initial segment does.
    let initial = SegmentPosition {
        start_offset: 0,
        length: (2 * BODY_BYTES) as u64,
        next_offset: 2,
        first_timestamp: 0,
    };
    journal
        .enable_segment_storage(initial, (4 * BODY_BYTES) as u64, None)
        .await
        .unwrap();
    drop(journal);

    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();

    assert_eq!(journal.segment_checkpoint(), Some(initial));
    assert_eq!(journal.segment_reference(second.header()), references[1]);
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered[0].as_slice(), first.as_slice());
    assert_eq!(recovered[1].as_slice(), second.as_slice());
}

#[compio::test]
async fn given_a_retained_roll_when_checkpointing_and_truncating_should_replay_it_once() {
    const BODY_BYTES: usize = 4096;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), (4 * BODY_BYTES) as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let roll = roll_segment_prepare(2, first.header().checksum);
    let second = segment_prepare(3, roll.header().checksum, 1, BODY_BYTES);
    let dropped = segment_prepare(4, second.header().checksum, 2, BODY_BYTES);
    journal
        .append_batch_buffered(&[
            first.clone().into_frozen(),
            roll.into_frozen(),
            second.clone().into_frozen(),
            dropped.into_frozen(),
        ])
        .await
        .unwrap();
    journal.sync().await.unwrap();
    journal.checkpoint(1).await.unwrap();
    journal.truncate_from(4).await.unwrap();

    let replacement = segment_prepare(4, second.header().checksum, 2, BODY_BYTES / 2);
    journal
        .append(replacement.clone().into_frozen())
        .await
        .unwrap();
    assert_eq!(
        journal
            .segment_reference(replacement.header())
            .unwrap()
            .start_offset,
        1
    );
    drop(journal);

    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(journal.prepares().await.unwrap().len(), 4);
    assert_eq!(journal.segment_checkpoint().unwrap().next_offset, 1);
}

#[compio::test]
async fn oversized_durable_segment_layout_is_refused_before_recovery_allocation() {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(
            SegmentPosition::default(),
            PARTITION_WAL_BLOCK_SIZE as u64,
            None,
        )
        .await
        .unwrap();
    let mut state = journal.state;
    state.segment_storage.as_mut().unwrap().max_size = iggy_common::MAX_TOPIC_SEGMENT_SIZE + 1;
    let encoded = state.encode(1);
    assert!(JournalState::decode(encoded.as_slice()).is_err());
    std::fs::write(directory.join("frontier"), encoded.as_slice()).unwrap();
    drop(journal);
    assert!(
        PartitionPrepareJournal::open_with_options(
            &directory,
            42,
            7,
            DiskStorage,
            WalOpenOptions {
                capacity: PARTITION_WAL_BYTES_MAX,
                preallocate_segments: true,
                ..WalOpenOptions::default()
            },
        )
        .await
        .is_err()
    );
    assert!(!partition.path().join("00000000000000000000.log").exists());
}

#[test]
fn frontier_magic_is_protected_with_legacy_reader_and_writer_compatibility() {
    for segment_references in [false, true] {
        let state = JournalState {
            group: 42,
            incarnation: 7,
            segment_references,
            ..JournalState::default()
        };
        let encoded = state.encode(1);
        assert_eq!(JournalState::decode(encoded.as_slice()).unwrap().0, state);
        // The old reader hashes the same payload and ignores reserved bytes.
        assert_eq!(
            u64::from_le_bytes(encoded.as_slice()[8..16].try_into().unwrap()),
            XxHash3_64::oneshot(&encoded.as_slice()[16..])
        );
        assert_eq!(
            encoded.as_slice()[SEGMENT_REFERENCES_FLAG],
            u8::from(segment_references)
        );
        // Both single-block magics are refused, which is what keeps a build
        // that predates the slots from reading block 0 as the whole record.
        // `IGGYWAL3` gave the reserved bytes a meaning this build ignores.
        for magic in [b"IGGYWAL1", b"IGGYWAL2", b"IGGYWAL3"] {
            let mut legacy = state.encode(1);
            legacy.as_mut_slice()[..8].copy_from_slice(magic);
            assert!(JournalState::decode(legacy.as_slice()).is_err());
        }
        // The magic is outside the checksummed range, so damaging it is
        // caught only by the copy inside that range.
        let mut damaged = state.encode(1);
        damaged.as_mut_slice()[SEALED_STATE_MAGIC_OFFSET..SEALED_STATE_MAGIC_OFFSET + 8].fill(0);
        let checksum = XxHash3_64::oneshot(&damaged.as_slice()[16..]);
        damaged.as_mut_slice()[8..16].copy_from_slice(&checksum.to_le_bytes());
        assert!(JournalState::decode(damaged.as_slice()).is_err());
    }
}

#[compio::test]
async fn given_checkpointed_history_when_reanchoring_a_reserved_gap_should_preserve_repair_bodies()
{
    const BODY_BYTES: usize = 4096;
    const RESERVED_OFFSET: u64 = 8;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), (4 * BODY_BYTES) as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    journal.append(first.clone().into_frozen()).await.unwrap();
    let frontier = std::fs::read(directory.join(FRONTIER_FILE_NAME)).unwrap();
    assert!(
        journal
            .reanchor_segment_storage(RESERVED_OFFSET)
            .await
            .is_err()
    );
    assert_eq!(
        std::fs::read(directory.join(FRONTIER_FILE_NAME)).unwrap(),
        frontier,
        "uncheckpointed history must not be replaced by an empty append point"
    );
    journal.checkpoint(1).await.unwrap();
    assert!(journal.reanchor_segment_storage(0).await.is_err());
    journal
        .reanchor_segment_storage(RESERVED_OFFSET)
        .await
        .unwrap();
    drop(journal);

    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(journal.head(), 1);
    assert_eq!(journal.checkpoint_op(), 1);
    assert_eq!(
        journal.segment_checkpoint(),
        Some(SegmentPosition {
            start_offset: RESERVED_OFFSET,
            length: 0,
            next_offset: RESERVED_OFFSET,
            first_timestamp: 0,
        })
    );
    assert_eq!(
        journal.prepares().await.unwrap()[0].as_slice(),
        first.as_slice()
    );
    let second = segment_prepare(2, first.header().checksum, RESERVED_OFFSET, BODY_BYTES);
    journal.append(second.clone().into_frozen()).await.unwrap();
    drop(journal);

    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered.len(), 2);
    assert_eq!(recovered[0].as_slice(), first.as_slice());
    assert_eq!(recovered[1].as_slice(), second.as_slice());
    assert_eq!(
        std::fs::read(partition.path().join(format!("{RESERVED_OFFSET:020}.log"))).unwrap(),
        second.as_slice()[size_of::<PrepareHeader>()..]
    );
}

#[compio::test]
async fn owned_segments_rollback_physical_tails_without_advancing_the_checkpoint() {
    const BODY_BYTES: usize = 8192;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), (2 * BODY_BYTES) as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let second = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
    let third = segment_prepare(3, second.header().checksum, 2, BODY_BYTES);
    journal
        .append_batch_buffered(&[
            first.clone().into_frozen(),
            second.clone().into_frozen(),
            third.clone().into_frozen(),
        ])
        .await
        .unwrap();
    journal.sync().await.unwrap();
    assert_eq!(journal.size_bytes(), (3 * PARTITION_WAL_BLOCK_SIZE) as u64);
    assert_eq!(
        journal.segment_checkpoint(),
        Some(SegmentPosition::default())
    );
    journal.checkpoint(1).await.unwrap();
    let checkpoint = SegmentPosition {
        start_offset: 0,
        length: BODY_BYTES as u64,
        next_offset: 1,
        first_timestamp: 0,
    };
    assert_eq!(journal.segment_checkpoint(), Some(checkpoint));
    journal.truncate_from(2).await.unwrap();
    assert_eq!(
        std::fs::metadata(partition.path().join("00000000000000000000.log"))
            .unwrap()
            .len(),
        BODY_BYTES as u64
    );
    assert!(!partition.path().join("00000000000000000002.log").exists());
    let replacement = segment_prepare(2, first.header().checksum, 1, BODY_BYTES / 2);
    journal
        .append(replacement.clone().into_frozen())
        .await
        .unwrap();
    drop(journal);
    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(journal.segment_checkpoint(), Some(checkpoint));
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered[0].as_slice(), first.as_slice());
    assert_eq!(recovered[1].as_slice(), replacement.as_slice());
    assert!(!partition.path().join("00000000000000000002.log").exists());
}

#[compio::test]
async fn given_a_truncated_roll_when_the_replacement_rolls_at_the_same_offset_should_replace_the_public_file()
 {
    const BODY_BYTES: usize = 8192;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), BODY_BYTES as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    let dropped = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
    journal.append(first.clone().into_frozen()).await.unwrap();
    journal.append(dropped.into_frozen()).await.unwrap();
    journal.truncate_from(2).await.unwrap();
    let rolled = partition.path().join("00000000000000000001.log");
    assert_eq!(std::fs::metadata(&rolled).unwrap().len(), BODY_BYTES as u64);

    let replacement = segment_prepare(2, first.header().checksum, 1, BODY_BYTES / 2);
    journal
        .append(replacement.clone().into_frozen())
        .await
        .unwrap();
    assert_eq!(
        std::fs::read(&rolled).unwrap(),
        replacement.as_slice()[size_of::<PrepareHeader>()..],
        "the replacement segment must not keep the truncated suffix's bytes"
    );
    drop(journal);

    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered[0].as_slice(), first.as_slice());
    assert_eq!(recovered[1].as_slice(), replacement.as_slice());
}

#[compio::test]
async fn given_a_rewind_across_two_rolls_when_the_replacement_rolls_elsewhere_should_leave_no_orphan_segment()
 {
    const BODY_BYTES: usize = 8192;
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), (2 * BODY_BYTES) as u64, None)
        .await
        .unwrap();
    let first = segment_prepare(1, 0, 0, BODY_BYTES);
    journal.append(first.clone().into_frozen()).await.unwrap();
    let mut parent = first.header().checksum;
    for (op, offset) in (2..=5).zip(1..) {
        let dropped = segment_prepare(op, parent, offset, BODY_BYTES);
        parent = dropped.header().checksum;
        journal.append(dropped.into_frozen()).await.unwrap();
    }
    assert_eq!(
        segment_names(partition.path()),
        [
            "00000000000000000000.log",
            "00000000000000000002.log",
            "00000000000000000004.log"
        ]
    );

    journal.truncate_from(2).await.unwrap();
    // Shorter bodies fill segment 0 through offset 2, so the replacement
    // rolls at 3 and the dropped segment at 2 would sit inside segment 0.
    let mut replacements = Vec::new();
    let mut parent = first.header().checksum;
    for (op, offset, body) in [
        (2, 1, BODY_BYTES / 2),
        (3, 2, BODY_BYTES / 2),
        (4, 3, BODY_BYTES),
    ] {
        let replacement = segment_prepare(op, parent, offset, body);
        parent = replacement.header().checksum;
        journal
            .append(replacement.clone().into_frozen())
            .await
            .unwrap();
        replacements.push(replacement);
    }
    let expected = ["00000000000000000000.log", "00000000000000000003.log"];
    assert_eq!(segment_names(partition.path()), expected);
    drop(journal);

    let journal = PartitionPrepareJournal::open(&directory, 42, 7)
        .await
        .unwrap();
    assert_eq!(segment_names(partition.path()), expected);
    let recovered = journal.prepares().await.unwrap();
    assert_eq!(recovered.len(), 4);
    assert_eq!(recovered[0].as_slice(), first.as_slice());
    for (recovered, replacement) in recovered[1..].iter().zip(&replacements) {
        assert_eq!(recovered.as_slice(), replacement.as_slice());
    }
}

fn roll_segment_prepare(op: u64, parent: u128) -> Message<PrepareHeader> {
    let size = size_of::<PrepareHeader>();
    Message::<PrepareHeader>::new(size).transmute_header(|_, header: &mut PrepareHeader| {
        header.command = Command::Prepare;
        header.operation = Operation::RollSegment;
        header.group = 42;
        header.op = op;
        header.parent = parent;
        header.client = 0;
        header.request = op;
        header.session = 1;
        header.retry_capacity = 0;
        header.size = u32::try_from(size).unwrap();
        header.checksum = header.identity_checksum();
    })
}
