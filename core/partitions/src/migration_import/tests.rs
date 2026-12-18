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
use iggy_binary_protocol::batch::{MAX_TIMESTAMP_DELTA_MICROS, decode_batch_slice};

const PARTITION_ID: usize = 2;

#[test]
fn given_messages_of_two_source_batches_when_building_should_keep_every_field() {
    let messages = vec![
        message(40, 1_000, 500, b"first"),
        message(41, 1_000, 520, b"second"),
        with_headers(message(42, 2_000, 400, b"third"), b"\x01\x02"),
    ];

    let batches = stored_batches(&messages);

    assert_eq!(batches.len(), 2);
    assert_eq!(read_back(&batches), messages);
}

#[test]
fn given_origin_timestamps_wider_than_one_batch_when_building_should_split_and_keep_them() {
    let wide = MAX_TIMESTAMP_DELTA_MICROS + 1;
    let messages = vec![
        message(0, 9_000, 10, b"early"),
        message(1, 9_000, 10 + wide, b"late"),
    ];

    let batches = stored_batches(&messages);

    assert_eq!(batches.len(), 2);
    assert_eq!(read_back(&batches), messages);
}

#[test]
fn given_an_imported_message_with_id_zero_when_building_should_keep_zero() {
    let messages = vec![ImportedMessage {
        id: 0,
        ..message(3, 1, 1, b"a")
    }];
    let verified = verified(&messages);
    let batch = import_batches(&verified, 0).next().unwrap();
    assert_eq!(batch.count(), 1);
    let request = batch
        .request(namespace(), 7, 31, LinkedStart::Next)
        .unwrap();
    let read = imported_messages(&Bytes::copy_from_slice(request.body())).expect("messages");
    assert_eq!(read, messages);
}

#[test]
fn given_messages_that_no_source_stored_when_building_should_refuse_them() {
    assert!(WireImportedBatches::new(2, &[]).is_err());
    let messages = [message(5, 1, 1, b"a"), message(7, 1, 1, b"b")];
    assert!(WireImportedBatches::new(2, &messages).is_err());
}

#[test]
fn given_a_verified_import_when_linking_should_keep_the_source_frames_and_refuse_other_partitions()
{
    let source = verified(&[
        message(40, 1000, 500, b"first"),
        message(41, 1000, 520, b"second"),
    ]);
    let batch = import_batches(&source, 0).next().unwrap();
    let start = LinkedStart::AfterGap { gap_start: 0 };
    assert!(matches!(
        batch.request(IggyNamespace::new(1, 1, 3), 7, 31, start),
        Err(LinkedAppendError::NotLinkedBatch)
    ));
    let request = batch.request(namespace(), 7, 31, start).unwrap();
    assert_eq!(request.header().group, namespace().inner());
    assert_eq!(request.header().partition_incarnation, 7);
    assert_eq!(request.header().metadata_watermark, 31);
    let linked = decode_batch_slice(request.body()).unwrap();
    assert_eq!(linked.header.linked, Some(start));
    assert_eq!(linked.blob(), source.batches().next().unwrap().blob());
}

#[test]
fn given_a_resent_prefix_when_splitting_a_batch_should_preserve_each_remaining_message() {
    let messages = [
        message(40, 900, 0, b"one"),
        message(41, 1000, 100, b"two"),
        with_headers(message(42, 1000, 310, b"three"), b"header"),
        message(43, 1000, 300, b"four"),
        message(44, 1100, 400, b"last"),
    ];
    let source = verified(&messages);
    for skip in 0..=source.message_count() {
        let records: Vec<_> = import_batches(&source, skip)
            .map(|batch| {
                batch
                    .request(namespace(), 7, 31, LinkedStart::Next)
                    .unwrap()
                    .body()
                    .to_vec()
            })
            .collect();
        assert_eq!(read_back(&records), &messages[skip as usize..]);
    }
}

#[test]
fn given_a_log_position_when_placing_a_request_should_allow_only_the_first_gap() {
    assert_eq!(
        place_import(100, 0),
        Ok(ImportPlacement::Append(LinkedGap::Continue))
    );
    assert_eq!(
        place_import(100, 100),
        Ok(ImportPlacement::Append(LinkedGap::Refuse))
    );
    assert_eq!(place_import(90, 100), Ok(ImportPlacement::Resent));
    assert_eq!(
        place_import(101, 100),
        Err(ImportBatchError::SkipsOffsets {
            base_offset: 101,
            next_offset: 100,
        })
    );
}

#[test]
fn given_a_resent_request_when_verifying_should_take_only_an_exact_duplicate() {
    let stored = vec![
        message(40, 1_000, 500, b"first"),
        message(41, 1_000, 520, b"x"),
    ];
    let changed_payload = vec![
        message(40, 1_000, 500, b"first"),
        message(41, 1_000, 520, b"y"),
    ];
    let changed_timestamp = message(40, 1_001, 500, b"first");
    let straddling = vec![message(41, 1_000, 520, b"x"), message(42, 1_000, 520, b"z")];

    let compare =
        |messages: &[ImportedMessage]| verify_resent(&stored, verified(messages).messages(), 42);
    assert_eq!(compare(&stored), Ok(2));
    assert_eq!(
        compare(&changed_payload),
        Err(ImportBatchError::ConflictingDuplicate { offset: 41 })
    );
    for changed in [
        changed_timestamp,
        ImportedMessage {
            id: 0,
            ..stored[0].clone()
        },
        ImportedMessage {
            origin_timestamp: 111,
            ..stored[0].clone()
        },
        with_headers(stored[0].clone(), b"changed"),
    ] {
        assert_eq!(
            compare(&[changed]),
            Err(ImportBatchError::ConflictingDuplicate { offset: 40 })
        );
    }
    assert_eq!(
        compare(&straddling),
        Err(ImportBatchError::StraddlesEnd { next_offset: 42 })
    );
}

fn verified(messages: &[ImportedMessage]) -> WireImportedBatches {
    WireImportedBatches::new(u32::try_from(PARTITION_ID).unwrap(), messages).unwrap()
}

fn stored_batches(messages: &[ImportedMessage]) -> Vec<Vec<u8>> {
    import_batches(&verified(messages), 0)
        .map(|batch| {
            batch
                .request(namespace(), 7, 31, LinkedStart::Next)
                .unwrap()
                .body()
                .to_vec()
        })
        .collect()
}

fn namespace() -> IggyNamespace {
    IggyNamespace::new(1, 1, PARTITION_ID)
}

fn message(offset: u64, timestamp: u64, origin_timestamp: u64, payload: &[u8]) -> ImportedMessage {
    ImportedMessage {
        offset,
        id: u128::from(offset) + 1_000,
        timestamp,
        origin_timestamp,
        user_headers: Bytes::new(),
        payload: Bytes::copy_from_slice(payload),
    }
}

fn with_headers(message: ImportedMessage, user_headers: &[u8]) -> ImportedMessage {
    ImportedMessage {
        user_headers: Bytes::copy_from_slice(user_headers),
        ..message
    }
}

/// The messages a poll of `batches` returns.
fn read_back(batches: &[Vec<u8>]) -> Vec<ImportedMessage> {
    for batch in batches {
        let header = decode_batch_slice(batch)
            .expect("a stored batch decodes")
            .header;
        assert_eq!(header.partition_id, PARTITION_ID as u64);
    }
    imported_messages(&Bytes::from(batches.concat())).expect("stored batches decode")
}
