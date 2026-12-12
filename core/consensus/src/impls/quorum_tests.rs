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

//! Pin the three quorum sizes for replica counts 1 through 8. The
//! intersection asserts are the safety properties: replication and
//! view-change quorums must overlap, so a committed op is visible to the
//! next view, and replication and nack quorums must overlap, so an op that
//! may have committed can never gather a nack quorum.

use super::*;
use crate::LocalPipeline;
use server_common::sharding::METADATA_GROUP;

use crate::test_bus::NoopBus;

fn consensus_with_replica_count(replica_count: u8) -> VsrConsensus<NoopBus, LocalPipeline> {
    VsrConsensus::new(
        1,
        0,
        replica_count,
        METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
    )
}

#[test]
fn given_any_replica_count_when_sizing_quorums_should_intersect() {
    for replica_count in 1u8..=REPLICAS_MAX_U8 {
        let consensus = consensus_with_replica_count(replica_count);
        let count = usize::from(replica_count);

        assert!(
            consensus.quorum_replication() + consensus.quorum_view_change() > count,
            "replication+view-change must intersect at replica_count={replica_count}"
        );
        assert!(
            consensus.quorum_nack_prepare() + consensus.quorum_replication() > count,
            "nack+replication must intersect at replica_count={replica_count}"
        );
        assert!(consensus.quorum_replication() <= count);
        assert!(consensus.quorum_view_change() <= count);
        assert!(consensus.quorum_nack_prepare() <= count);
    }
}

/// `REPLICAS_MAX` as a `u8` for loop bounds.
const REPLICAS_MAX_U8: u8 = {
    assert!(REPLICAS_MAX <= u8::MAX as usize);
    #[expect(
        clippy::cast_possible_truncation,
        reason = "the assert above bounds `REPLICAS_MAX` by `u8::MAX`"
    )]
    {
        REPLICAS_MAX as u8
    }
};
