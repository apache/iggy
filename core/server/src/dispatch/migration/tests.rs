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

#[test]
fn given_a_key_file_when_parsing_should_require_64_hex_characters() {
    assert_eq!(
        parse_key(&"07".repeat(32)).unwrap(),
        [7; ATTESTATION_KEY_LEN]
    );
    assert!(matches!(
        parse_key(&"00".repeat(32)),
        Err(AttestationKeyError::Zero)
    ));
    for bad in [
        "07".repeat(31),
        "zz".repeat(32),
        "+1".repeat(32),
        "01".repeat(33),
        "é".repeat(32),
        " 1".repeat(32),
    ] {
        assert!(matches!(parse_key(&bad), Err(AttestationKeyError::Format)));
    }
}

#[test]
fn given_a_send_body_when_peeking_should_find_only_a_producer_batch() {
    let metadata = [0u8; 6];
    let mut body = Vec::new();
    body.extend_from_slice(&u32::try_from(metadata.len()).expect("len").to_le_bytes());
    body.extend_from_slice(&metadata);
    body.extend_from_slice(&[0; BATCH_PRODUCER_OFFSET + 1]);
    assert!(!carries_producer(&body));
    let flags = body.len() - 1;
    body[flags] = PRODUCER_PRESENT;
    assert!(carries_producer(&body));
    assert!(!carries_producer(&body[..flags]), "a truncated batch");
    assert!(!carries_producer(&[0xff; 3]));
}
