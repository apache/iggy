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

/// Each answer to a missing id on its own, so neither hides behind the other in the maximum.
/// The id is past the compact varint boundary.
#[test]
fn given_a_missing_group_when_pricing_each_answer_should_match_the_encoder() {
    let group_id = StrBytes::from_string("m".repeat(200));
    for version in 0..=6 {
        let header = kafka_response_header_len(API_KEY_DESCRIBE_GROUPS, version);
        let fixed = describe_fixed_len(version, 1);
        let encoded = |group: DescribedGroup| {
            header
                + encode_response(version, vec![group])
                    .expect("described group encodes")
                    .len()
        };
        assert_eq!(
            fixed + dead_described_len(version, &group_id),
            encoded(missing_group(version, &group_id)),
            "version {version} dead"
        );
        assert_eq!(
            fixed + offsets_only_described_len(version, &group_id),
            encoded(offsets_only_group(version, &group_id)),
            "version {version} offsets only"
        );
    }
}
