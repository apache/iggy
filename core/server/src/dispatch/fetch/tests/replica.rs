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
use iggy_binary_protocol::codes::FETCH_MESSAGES_FROM_REPLICA_CODE;
use std::pin::pin;

#[compio::test]
async fn given_a_replica_fetch_that_needs_stored_offsets_when_served_should_deny_invalid_command() {
    let fixture = Fixture::new(2);
    let committing = FetchMessagesRequest {
        auto_commit: true,
        ..fetch_of(vec![fixture.target(0, WirePollingStrategy::offset(0))])
    };
    let next = fetch_of(vec![
        fixture.target(0, WirePollingStrategy::offset(0)),
        fixture.target(1, WirePollingStrategy::next()),
    ]);
    // A group read never leaves the primary, which holds the group's ownership.
    let group = FetchMessagesRequest {
        consumer: WireConsumer::consumer_group(WireIdentifier::numeric(CONSUMER_ID)),
        ..fetch_of(vec![fixture.target(0, WirePollingStrategy::offset(0))])
    };
    for (wire, case) in [
        (committing, "an auto_commit fetch"),
        (next, "a next target"),
        (group, "a consumer group fetch"),
    ] {
        fixture.bus.client_replies.borrow_mut().clear();
        fixture
            .serve_code_from(
                ClientOrigin::capture(&fixture.bus, TRANSPORT),
                FETCH_MESSAGES_FROM_REPLICA_CODE,
                &wire.to_bytes(),
            )
            .await;
        let replies = fixture.bus.client_replies.borrow();
        assert_eq!(replies.len(), 1, "{case} gets one reply");
        assert_eq!(
            reply_status(&replies[0].1),
            IggyError::InvalidCommand.as_code(),
            "{case} is denied as an invalid command"
        );
    }
    assert!(
        fixture.owner_frames().is_empty(),
        "a refused replica fetch reaches no owner"
    );
}

#[compio::test]
async fn given_a_fetch_when_served_should_need_the_primary_only_unless_from_a_replica() {
    for from_replica in [false, true] {
        let fixture = Fixture::new(1);
        let wire = fetch_of(vec![fixture.target(0, WirePollingStrategy::offset(0))]);
        let fetch = fixture.fetch_holding_from(&wire, from_replica);
        let mut fetch = pin!(fetch);
        assert!(futures::poll!(fetch.as_mut()).is_pending());
        let wait = fixture.answer_wait(Vec::new());
        assert_eq!(
            wait.needs_primary(),
            !from_replica,
            "the wait on the owner of a fetch from a replica: {from_replica}"
        );
    }
}
