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

const SENTINEL: &str = "change-log-sentinel-6f1d";

const NO_ITEMS: [WireMetadataItem; 0] = [];

#[test]
fn given_sentinel_in_every_hidden_option_when_recording_should_never_encode_it() {
    for scope in [
        OptionsScope::Stream,
        OptionsScope::Topic,
        OptionsScope::User,
    ] {
        for descriptor in descriptors_for(scope).filter(|descriptor| {
            descriptor.visibility != OptionVisibility::Public
                || descriptor.storage != OptionStorage::Map
        }) {
            let mut options = ResourceOptions::new();
            options.insert(
                HeaderKey::from(descriptor.key),
                OptionValue::explicit(HeaderValue::try_from(SENTINEL).expect("valid value")),
            );
            let body = match scope {
                OptionsScope::User => WireMetadataChange::UserCreated(
                    user_body(&User {
                        username: "alice".into(),
                        options,
                        ..User::default()
                    })
                    .expect("valid user"),
                ),
                OptionsScope::Topic => {
                    let stream = Stream {
                        name: "orders".into(),
                        ..Stream::default()
                    };
                    let topic = Topic {
                        name: "events".into(),
                        options,
                        ..Topic::default()
                    };
                    WireMetadataChange::TopicCreated(topic_body(&stream, &topic).expect("valid"))
                }
                OptionsScope::Stream => WireMetadataChange::StreamCreated(
                    stream_body(&Stream {
                        name: "orders".into(),
                        options,
                        ..Stream::default()
                    })
                    .expect("valid stream"),
                ),
            };
            assert!(
                !contains(&body.body_bytes(), SENTINEL.as_bytes()),
                "{scope:?} record echoed {:?}",
                descriptor.key
            );
        }
    }
}

#[test]
fn given_unreadable_critical_state_when_recording_should_mark_options_unreadable() {
    let mut options = ResourceOptions::new();
    options.insert(
        HeaderKey::from(OptionKey::EncryptionKeyWrapped),
        OptionValue::explicit(HeaderValue::try_from(SENTINEL).expect("valid value")),
    );

    let body = stream_body(&Stream {
        name: "orders".into(),
        options,
        ..Stream::default()
    })
    .expect("valid stream");

    assert_eq!(body.options, WireChangeOptions::Unreadable);
}

#[test]
fn given_state_when_paging_one_item_at_a_time_should_equal_one_page_in_group_and_key_order() {
    let harness = Harness::with_group(2);
    harness.commit(
        ROOT_CALLER,
        Operation::CreateStream,
        &create_stream("audit"),
    );
    harness.commit(
        ROOT_CALLER,
        Operation::CreateConsumerGroup,
        &create_group("shipping"),
    );
    harness.commit(
        ROOT_CALLER,
        Operation::CreateUser,
        &create_user("alice", None),
    );
    let session = harness.register(CLIENT_A, ALICE);
    harness.join(CLIENT_A, session);
    // A second member makes the walk continue inside the group of its cursor.
    let second = harness.register(CLIENT_B, ALICE);
    harness.join(CLIENT_B, second);
    harness.commit(
        ROOT_CALLER,
        Operation::CreatePersonalAccessToken,
        &CreatePersonalAccessTokenRequest {
            user_id: ALICE,
            name: name("ci"),
            expiry: 0,
            token_hash: [b'f'; PAT_TOKEN_HASH_BYTES],
        },
    );

    let whole = harness.scan(&[], 1000);
    let one_by_one = harness.scan(&[], 1);

    assert_eq!(one_by_one, whole);
    let groups: Vec<_> = whole.iter().map(WireMetadataCurrentItem::group).collect();
    let mut sorted = groups.clone();
    sorted.sort();
    assert_eq!(groups, sorted, "items come in group order");
    let count = |group| groups.iter().filter(|item| **item == group).count();
    assert_eq!(count(WireMetadataChangeGroup::Streams), 2);
    assert_eq!(count(WireMetadataChangeGroup::Topics), 1);
    assert_eq!(count(WireMetadataChangeGroup::Partitions), 1);
    assert_eq!(count(WireMetadataChangeGroup::ConsumerGroups), 2);
    assert_eq!(count(WireMetadataChangeGroup::ConsumerGroupMembers), 2);
    assert_eq!(count(WireMetadataChangeGroup::Users), 2);
    assert_eq!(count(WireMetadataChangeGroup::PersonalAccessTokens), 1);
    assert_eq!(count(WireMetadataChangeGroup::Sessions), 3);
}

#[test]
fn given_delete_and_rename_between_pages_when_continuing_should_seek_past_the_last_key() {
    let harness = Harness::new();
    for stream_name in ["orders", "audit", "billing"] {
        harness.commit(
            ROOT_CALLER,
            Operation::CreateStream,
            &create_stream(stream_name),
        );
    }
    let streams = [MetadataChangeGroup::Streams];
    let first = harness.current(&streams, None, 1, true);
    let token = first
        .current_page_token
        .clone()
        .expect("more streams follow");

    harness.commit(
        ROOT_CALLER,
        Operation::DeleteStream,
        &DeleteStreamRequest {
            stream_id: WireIdentifier::numeric(0),
        },
    );
    harness.commit(
        ROOT_CALLER,
        Operation::UpdateStreamResolved,
        &UpdateStreamResolvedRequest {
            stream_id: WireIdentifier::numeric(1),
            name: Some(name("invoices")),
            explicit_options: WireOptions::empty(),
            derived_options: WireOptions::empty(),
        },
    );
    harness.commit(
        ROOT_CALLER,
        Operation::CreateStream,
        &create_stream("orders"),
    );
    let second = harness.current(&streams, Some(&token), 10, true);

    let names: Vec<_> = second
        .items
        .iter()
        .map(|item| {
            let decoded = decoded_item(item);
            let WireMetadataCurrentItem::Stream(body) = &decoded else {
                panic!("expected a stream, got {decoded:?}");
            };
            (body.key.stream_id, body.name.as_str().to_owned())
        })
        .collect();
    assert_eq!(
        names,
        [(1, "invoices".to_owned()), (2, "billing".to_owned())],
        "the deleted key still seeks, and the recreated id below it is a change after the anchor"
    );
    assert_eq!(second.next, first.next, "every page carries the anchor");
    assert_eq!(second.current_page_token, None);
}

#[test]
fn given_continuation_above_the_applied_head_when_paging_should_answer_behind_with_the_token() {
    let harness = Harness::new();
    for stream_name in ["orders", "audit"] {
        harness.commit(
            ROOT_CALLER,
            Operation::CreateStream,
            &create_stream(stream_name),
        );
    }
    let streams = [MetadataChangeGroup::Streams];
    let mut token = harness
        .current(&streams, None, 1, true)
        .current_page_token
        .expect("more streams follow");
    token.required_head = harness.last_op() + 1;

    let page = harness.current(&streams, Some(&token), 10, true);

    assert_eq!(page.status, WireMetadataChangeStatus::Behind);
    assert_eq!(page.current_page_token, Some(token));
    assert_eq!(page.items, NO_ITEMS);
}

#[test]
fn given_anchor_evicted_between_pages_when_continuing_should_expire_without_items() {
    let harness = Harness::with_capacities(ChangeLogCapacities {
        resource: 2,
        activity: 16,
    });
    for stream_name in ["orders", "audit"] {
        harness.commit(
            ROOT_CALLER,
            Operation::CreateStream,
            &create_stream(stream_name),
        );
    }
    let streams = [MetadataChangeGroup::Streams];
    let token = harness
        .current(&streams, None, 1, true)
        .current_page_token
        .expect("more streams follow");
    for stream_name in ["billing", "shipping"] {
        harness.commit(
            ROOT_CALLER,
            Operation::CreateStream,
            &create_stream(stream_name),
        );
    }

    let page = harness.current(&streams, Some(&token), 10, true);

    assert_eq!(page.status, WireMetadataChangeStatus::Expired);
    assert_eq!(page.next, None);
    assert_eq!(page.items, NO_ITEMS);
    assert_eq!(page.current_page_token, None);
}

#[test]
fn given_mismatched_current_anchor_when_continuing_should_reset_without_a_cursor() {
    let harness = Harness::new();
    for stream_name in ["orders", "audit"] {
        harness.commit(
            ROOT_CALLER,
            Operation::CreateStream,
            &create_stream(stream_name),
        );
    }
    let streams = [MetadataChangeGroup::Streams];
    let token = harness
        .current(&streams, None, 1, true)
        .current_page_token
        .expect("more streams follow");

    for different_history in [true, false] {
        let mut mismatched = token.clone();
        if different_history {
            mismatched.anchor.log_id ^= 1;
        } else {
            mismatched.anchor.checksum ^= 1;
        }
        let page = harness.current(&streams, Some(&mismatched), 10, true);

        assert_eq!(page.status, WireMetadataChangeStatus::Reset);
        assert_eq!(page.next, None);
        assert_eq!(page.items, NO_ITEMS);
        assert_eq!(page.current_page_token, None);
    }
}

#[test]
fn given_protection_table_ahead_when_paging_sessions_should_answer_behind() {
    let harness = Harness::new();

    let sessions = harness.current(
        &[MetadataChangeGroup::Users, MetadataChangeGroup::Sessions],
        None,
        10,
        false,
    );
    let users = harness.current(&[MetadataChangeGroup::Users], None, 10, false);

    assert_eq!(sessions.status, WireMetadataChangeStatus::Behind);
    assert_eq!(users.status, WireMetadataChangeStatus::Ok);
}

#[test]
fn given_sessions_and_tokens_when_paging_should_carry_identities_only() {
    let harness = Harness::new();
    let token_hash = [b'f'; PAT_TOKEN_HASH_BYTES];
    harness.commit(
        ROOT_CALLER,
        Operation::CreatePersonalAccessToken,
        &CreatePersonalAccessTokenRequest {
            user_id: ROOT,
            name: name("ci"),
            expiry: 0,
            token_hash,
        },
    );

    let page = harness.current(
        &[
            MetadataChangeGroup::Users,
            MetadataChangeGroup::PersonalAccessTokens,
            MetadataChangeGroup::Sessions,
        ],
        None,
        100,
        true,
    );

    let root = WireUserKey::from(&harness.user(ROOT));
    let items: Vec<_> = page.items.iter().map(decoded_item).collect();
    assert!(
        items.contains(&WireMetadataCurrentItem::Session(WireSessionBody {
            user: root,
            client_id: ROOT_CLIENT,
            session: 1,
        }))
    );
    assert!(
        items.contains(&WireMetadataCurrentItem::PersonalAccessToken(
            WireTokenBody {
                user: root,
                name: name("ci"),
                expiry: 0,
            }
        ))
    );
    for item in &page.items {
        assert!(!contains(&item.body, &[0x5a; 32]), "no bind verifier");
        assert!(!contains(&item.body, &token_hash), "no token hash");
        assert!(!contains(&item.body, b"hash"), "no password hash");
    }
}

#[test]
fn given_an_admission_and_its_bind_when_applying_should_record_nothing_and_page_no_verifier() {
    let harness = Harness::new();
    let admitted = harness.commit(
        ROOT_CALLER,
        Operation::ManageClusterResolved,
        &admission_request(7, 0, None, EXPIRES_US),
    );
    let operation_id = harness.last_op();
    let bound = harness.commit(
        SERVER,
        Operation::BindClusterNode,
        &BindClusterNodeRequest {
            operation_id,
            storage_incarnation: 77,
            certificate: None,
        },
    );

    assert_eq!(admitted, NO_CHANGES);
    assert_eq!(bound, NO_CHANGES);
    let admission = harness
        .mux
        .streams()
        .admission(operation_id)
        .expect("admitted");
    assert_eq!(
        admission.bound_incarnation,
        iggy_common::StorageIncarnation::from(77)
    );
    // No group named reads every group.
    let page = harness.current(&[], None, 100, true);
    for item in &page.items {
        assert!(!contains(&item.body, &GRANT_VERIFIER), "no grant verifier");
    }
}

#[test]
fn given_users_and_members_when_paging_should_match_their_read_projections() {
    let harness = Harness::with_group(2);
    harness.commit(
        ROOT_CALLER,
        Operation::CreateUser,
        &create_user("alice", Some(stream_grants(&[0]))),
    );
    let session = harness.register(CLIENT_A, ALICE);
    harness.join(CLIENT_A, session);
    for transition in harness.mux.streams().consumer_group_pending_revocations() {
        harness.commit(
            SERVER,
            Operation::CompleteConsumerGroupRevocation,
            &CompleteConsumerGroupRevocationRequest {
                stream_id: WireIdentifier::numeric(transition.stream_id),
                topic_id: WireIdentifier::numeric(transition.topic_id),
                partition_id: transition.partition_id,
                installation: transition.installation,
                partition_op: 1,
            },
        );
    }

    let items = harness.scan(&[], 100);

    let alice = harness.user(ALICE);
    assert!(items.contains(&WireMetadataCurrentItem::User(
        user_body(&alice).expect("valid user")
    )));
    let details = harness
        .mux
        .streams()
        .consumer_group_details(
            &WireIdentifier::numeric(0),
            &WireIdentifier::numeric(0),
            &WireIdentifier::numeric(0),
        )
        .expect("group exists");
    let members: Vec<_> = items
        .iter()
        .filter_map(|item| {
            if let WireMetadataCurrentItem::ConsumerGroupMember(member) = item {
                Some((member.member_id, member.partition_ids.clone()))
            } else {
                None
            }
        })
        .collect();
    assert_eq!(
        members,
        [(details.members[0].id, details.members[0].partitions.clone())]
    );
    assert_eq!(members[0].1, [0, 1]);
}
