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
use crate::linked_append::{linked_request, linked_request_in};
use iggy_binary_protocol::batch::decode_batch_slice;

const PARTITION_ID: usize = 2;

#[test]
fn given_messages_of_two_source_batches_when_building_should_keep_every_field() {
    let messages = vec![
        message(40, 1_000, 500, b"first"),
        message(41, 1_000, 520, b"second"),
        with_headers(message(42, 2_000, 400, b"third"), b"\x01\x02"),
    ];

    let batches = stored_batches(namespace(), &messages).expect("batches build");

    assert_eq!(batches.len(), 2);
    assert_eq!(read_back(&batches), messages);
    for batch in &batches {
        let request = linked_request(namespace(), 7, 31, batch).expect("a whole stored batch");
        assert_eq!(request.header().group, namespace().inner());
    }
}

#[test]
fn given_origin_timestamps_wider_than_one_batch_when_building_should_split_and_keep_them() {
    let wide = MAX_TIMESTAMP_DELTA_MICROS + 1;
    let messages = vec![
        message(0, 9_000, 10, b"early"),
        message(1, 9_000, 10 + wide, b"late"),
    ];

    let batches = stored_batches(namespace(), &messages).expect("batches build");

    assert_eq!(batches.len(), 2);
    assert_eq!(read_back(&batches), messages);
}

#[test]
fn given_an_imported_message_with_id_zero_when_building_should_keep_zero() {
    let messages = vec![ImportedMessage {
        id: 0,
        ..message(3, 1, 1, b"a")
    }];
    let batch = import_batches(namespace(), &messages)
        .expect("step")
        .next()
        .expect("one batch")
        .expect("build");
    assert_eq!(batch.count, 1);
    let request = linked_request_in(namespace(), 7, 31, batch.buffer).expect("stored batch");
    let read = imported_messages(&Bytes::copy_from_slice(request.body())).expect("messages");
    assert_eq!(read, messages);
}

#[test]
fn given_messages_that_no_source_stored_when_building_should_refuse_them() {
    let cases = [
        (Vec::new(), ImportBatchError::Empty),
        (
            vec![message(5, 1, 1, b"a"), message(7, 1, 1, b"b")],
            ImportBatchError::NotContiguous {
                previous: 5,
                found: 7,
            },
        ),
    ];

    for (messages, expected) in cases {
        assert_eq!(stored_batches(namespace(), &messages), Err(expected));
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
    let changed_timestamp = vec![message(40, 1_001, 500, b"first")];
    let straddling = vec![message(41, 1_000, 520, b"x"), message(42, 1_000, 520, b"z")];

    assert_eq!(verify_resent(&stored, &stored, 42), Ok(()));
    assert_eq!(
        verify_resent(&stored, &changed_payload, 42),
        Err(ImportBatchError::ConflictingDuplicate { offset: 41 })
    );
    assert_eq!(
        verify_resent(&stored, &changed_timestamp, 42),
        Err(ImportBatchError::ConflictingDuplicate { offset: 40 })
    );
    assert_eq!(
        verify_resent(&stored, &straddling, 42),
        Err(ImportBatchError::StraddlesEnd { next_offset: 42 })
    );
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
