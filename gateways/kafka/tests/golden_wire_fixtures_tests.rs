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

//! Pins the exact bytes of the `ApiVersions` v1 and v3 and the `Metadata` v0 responses, so a
//! wrong varint, tagged-fields byte or field order fails here.
#![expect(
    clippy::expect_used,
    clippy::unwrap_used,
    unused_results,
    reason = "test code stops at the first broken assumption and discards the results that it \
              does not assert on"
)]

#[path = "common/codec.rs"]
mod codec;
#[path = "common/wire.rs"]
mod wire;

use bytes::Bytes;

use iggy_gateway_kafka::protocol::api::{
    API_KEY_API_VERSIONS, API_KEY_METADATA, BrokerAdvertise, handle_request,
};

use codec::Encoder;
use wire::build_api_versions_flexible_request;

#[tokio::test]
async fn golden_apiversions_v3_flexible_response_fixture() {
    // Field-by-field structural tests (`version_firewall_tests.rs`'s `apiversions_advertises_
    // exact_supported_ranges_v3_flexible`) check values against `SCOPED_API_KEYS`, but only this
    // exact-byte pin catches a wrong tagged-fields byte, wrong varint encoding, or misordered
    // field - the class of bug a value-only decode reads straight past.
    let broker = BrokerAdvertise::default();
    let request = build_api_versions_flexible_request("iggy-test", "0.1.0");
    let actual = handle_request(API_KEY_API_VERSIONS, 3, request, &broker)
        .await
        .expect_response("test request has acks != 0 and expects a response");

    // error_code=0, api_count=25 (compact array: N+1=26)
    // each entry followed by an empty tagged-fields byte; throttle_ms=0; top-level tagged fields
    let expected: [u8; 183] = [
        0x00, 0x00, // error_code
        0x1a, // compact array count (25+1)
        0x00, 0x00, 0x00, 0x00, 0x00, 0x09, 0x00, // key 0:  Produce         0-9 (advertised)
        0x00, 0x01, 0x00, 0x04, 0x00, 0x0C, 0x00, // key 1:  Fetch           4-12
        0x00, 0x02, 0x00, 0x01, 0x00, 0x07, 0x00, // key 2:  ListOffsets     1-7
        0x00, 0x03, 0x00, 0x00, 0x00, 0x09, 0x00, // key 3:  Metadata        0-9
        0x00, 0x08, 0x00, 0x02, 0x00, 0x09, 0x00, // key 8:  OffsetCommit    2-9
        0x00, 0x09, 0x00, 0x01, 0x00, 0x09, 0x00, // key 9:  OffsetFetch     1-9
        0x00, 0x0A, 0x00, 0x00, 0x00, 0x04, 0x00, // key 10: FindCoordinator 0-4
        0x00, 0x0B, 0x00, 0x00, 0x00, 0x09, 0x00, // key 11: JoinGroup       0-9
        0x00, 0x0C, 0x00, 0x00, 0x00, 0x04, 0x00, // key 12: Heartbeat       0-4
        0x00, 0x0D, 0x00, 0x00, 0x00, 0x05, 0x00, // key 13: LeaveGroup      0-5
        0x00, 0x0E, 0x00, 0x00, 0x00, 0x05, 0x00, // key 14: SyncGroup       0-5
        0x00, 0x0F, 0x00, 0x00, 0x00, 0x06, 0x00, // key 15: DescribeGroups  0-6
        0x00, 0x10, 0x00, 0x00, 0x00, 0x05, 0x00, // key 16: ListGroups      0-5
        0x00, 0x12, 0x00, 0x00, 0x00, 0x05, 0x00, // key 18: ApiVersions     0-5
        0x00, 0x13, 0x00, 0x02, 0x00, 0x05, 0x00, // key 19: CreateTopics    2-5
        0x00, 0x14, 0x00, 0x01, 0x00, 0x05, 0x00, // key 20: DeleteTopics    1-5
        0x00, 0x16, 0x00, 0x00, 0x00, 0x05, 0x00, // key 22: InitProducerId  0-5
        0x00, 0x20, 0x00, 0x01, 0x00, 0x04, 0x00, // key 32: DescribeConfigs 1-4
        0x00, 0x21, 0x00, 0x00, 0x00, 0x02, 0x00, // key 33: AlterConfigs    0-2
        0x00, 0x23, 0x00, 0x01, 0x00, 0x05, 0x00, // key 35: DescribeLogDirs 1-5
        0x00, 0x25, 0x00, 0x00, 0x00, 0x03, 0x00, // key 37: CreatePartitions 0-3
        0x00, 0x2A, 0x00, 0x00, 0x00, 0x02, 0x00, // key 42: DeleteGroups    0-2
        0x00, 0x2C, 0x00, 0x00, 0x00, 0x01, 0x00, // key 44: IncrementalAlterConfigs 0-1
        0x00, 0x2F, 0x00, 0x00, 0x00, 0x00, 0x00, // key 47: OffsetDelete    0-0
        0x00, 0x3C, 0x00, 0x00, 0x00, 0x02, 0x00, // key 60: DescribeCluster 0-2
        0x00, 0x00, 0x00, 0x00, // throttle_ms
        0x00, // top-level tagged fields
    ];
    assert_eq!(actual.as_ref(), &expected);
}

#[tokio::test]
async fn golden_apiversions_v1_response_fixture() {
    let broker = BrokerAdvertise::default();
    let actual = handle_request(API_KEY_API_VERSIONS, 1, Bytes::new(), &broker)
        .await
        .expect_response("test request has acks != 0 and expects a response");

    // error_code=0, api_count=25; Produce advertises min=0 per KAFKA-18659; throttle_ms=0
    let expected: [u8; 160] = [
        0x00, 0x00, // error_code
        0x00, 0x00, 0x00, 0x19, // api count = 25
        0x00, 0x00, 0x00, 0x00, 0x00, 0x09, // key 0:  Produce         0-9 (advertised)
        0x00, 0x01, 0x00, 0x04, 0x00, 0x0C, // key 1:  Fetch           4-12
        0x00, 0x02, 0x00, 0x01, 0x00, 0x07, // key 2:  ListOffsets     1-7
        0x00, 0x03, 0x00, 0x00, 0x00, 0x09, // key 3:  Metadata        0-9
        0x00, 0x08, 0x00, 0x02, 0x00, 0x09, // key 8:  OffsetCommit    2-9
        0x00, 0x09, 0x00, 0x01, 0x00, 0x09, // key 9:  OffsetFetch     1-9
        0x00, 0x0A, 0x00, 0x00, 0x00, 0x04, // key 10: FindCoordinator 0-4
        0x00, 0x0B, 0x00, 0x00, 0x00, 0x09, // key 11: JoinGroup       0-9
        0x00, 0x0C, 0x00, 0x00, 0x00, 0x04, // key 12: Heartbeat       0-4
        0x00, 0x0D, 0x00, 0x00, 0x00, 0x05, // key 13: LeaveGroup      0-5
        0x00, 0x0E, 0x00, 0x00, 0x00, 0x05, // key 14: SyncGroup       0-5
        0x00, 0x0F, 0x00, 0x00, 0x00, 0x06, // key 15: DescribeGroups  0-6
        0x00, 0x10, 0x00, 0x00, 0x00, 0x05, // key 16: ListGroups      0-5
        0x00, 0x12, 0x00, 0x00, 0x00, 0x05, // key 18: ApiVersions     0-5
        0x00, 0x13, 0x00, 0x02, 0x00, 0x05, // key 19: CreateTopics    2-5
        0x00, 0x14, 0x00, 0x01, 0x00, 0x05, // key 20: DeleteTopics    1-5
        0x00, 0x16, 0x00, 0x00, 0x00, 0x05, // key 22: InitProducerId  0-5
        0x00, 0x20, 0x00, 0x01, 0x00, 0x04, // key 32: DescribeConfigs 1-4
        0x00, 0x21, 0x00, 0x00, 0x00, 0x02, // key 33: AlterConfigs    0-2
        0x00, 0x23, 0x00, 0x01, 0x00, 0x05, // key 35: DescribeLogDirs 1-5
        0x00, 0x25, 0x00, 0x00, 0x00, 0x03, // key 37: CreatePartitions 0-3
        0x00, 0x2A, 0x00, 0x00, 0x00, 0x02, // key 42: DeleteGroups    0-2
        0x00, 0x2C, 0x00, 0x00, 0x00, 0x01, // key 44: IncrementalAlterConfigs 0-1
        0x00, 0x2F, 0x00, 0x00, 0x00, 0x00, // key 47: OffsetDelete    0-0
        0x00, 0x3C, 0x00, 0x00, 0x00, 0x02, // key 60: DescribeCluster 0-2
        0x00, 0x00, 0x00, 0x00, // throttle_ms
    ];
    assert_eq!(actual.as_ref(), &expected);
}

#[tokio::test]
async fn golden_metadata_v0_single_topic_response_fixture() {
    let mut request = Encoder::with_capacity(32);
    request.write_i32(1); // one topic
    request
        .write_nullable_string(Some("orders"))
        .expect("topic name fits");
    let req_bytes = request.freeze();

    let actual = handle_request(API_KEY_METADATA, 0, req_bytes, &BrokerAdvertise::default())
        .await
        .expect_response("test request has acks != 0 and expects a response");

    // Metadata v0 layout: brokers[], topics[]  (no controller_id - added in v1)
    // brokers[1]: node_id=1, host=127.0.0.1, port=9093
    // topics[1]: topic_error=3, topic_name=orders (echoed from the request), partitions[0]
    let expected: [u8; 41] = [
        0x00, 0x00, 0x00, 0x01, // broker count
        0x00, 0x00, 0x00, 0x01, // node id
        0x00, 0x09, // host len
        0x31, 0x32, 0x37, 0x2e, 0x30, 0x2e, 0x30, 0x2e, 0x31, // "127.0.0.1"
        0x00, 0x00, 0x23, 0x85, // port 9093
        0x00, 0x00, 0x00, 0x01, // topic count
        0x00, 0x03, // topic error code
        0x00, 0x06, // topic name len
        0x6f, 0x72, 0x64, 0x65, 0x72, 0x73, // "orders"
        0x00, 0x00, 0x00, 0x00, // partition count
    ];
    assert_eq!(actual.as_ref(), &expected);
}
