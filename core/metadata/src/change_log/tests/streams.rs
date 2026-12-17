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

const OLD_CONFIG_KEY: &str = "/rvT1xP4V8u1EAhk4xDdqzqM2UOPXyy9XYkl4uRShgE=";

const NEW_CONFIG_KEY: &str = "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=";

#[test]
fn given_created_stream_when_applying_should_record_its_identity_and_public_options() {
    let harness = Harness::new();
    let committed = harness.commit(
        ROOT_CALLER,
        Operation::CreateStream,
        &create_stream("orders"),
    );
    let op = harness.last_op();

    let stream = harness.stream(0);
    assert_eq!(actors(&committed), [Some(ROOT)]);
    assert_eq!(
        decoded(&committed),
        [WireMetadataChange::StreamCreated(WireStreamBody {
            key: WireStreamKey {
                stream_id: 0,
                stream_created_op: op,
            },
            created_at: stream.created_at.as_micros(),
            name: name("orders"),
            options: read_projection(OptionsScope::Stream, &stream.options),
        })]
    );
}

#[test]
fn given_a_shadow_stream_when_created_should_record_its_origin_as_a_derived_option() {
    let harness = Harness::new();
    let committed = harness.commit(
        SERVER,
        Operation::ShadowTopic,
        &ShadowTopicRequest::CreateStream {
            source: ShadowStream {
                origin: "dc-a".to_owned(),
                cluster_uid: 0x0a0a,
                stream_id: 7,
            },
            name: name("__shadow_dc-a_orders"),
        },
    );

    let changes = decoded(&committed);
    let [WireMetadataChange::StreamCreated(body)] = changes.as_slice() else {
        panic!("one stream created: {changes:?}");
    };
    let WireChangeOptions::Readable { derived, .. } = &body.options else {
        panic!("readable options: {:?}", body.options);
    };
    let origin = derived
        .iter()
        .find(|entry| entry.key == b"shadow_origin")
        .expect("the origin is reported");
    assert_eq!(origin.value, b"dc-a");
}

#[test]
fn given_a_shadow_topic_when_adopted_should_report_the_geo_type_and_resize_policy() {
    let harness = Harness::new();
    let source = ShadowStream {
        origin: "dc-a".to_owned(),
        cluster_uid: 0x0a0a,
        stream_id: 7,
    };
    harness.commit(
        SERVER,
        Operation::ShadowTopic,
        &ShadowTopicRequest::CreateStream {
            source: source.clone(),
            name: name("__shadow_dc-a_orders"),
        },
    );
    let committed = harness.commit(
        SERVER,
        Operation::ShadowTopic,
        &ShadowTopicRequest::AdoptTopic {
            target: ShadowTopicTarget {
                stream_id: 0,
                source,
                topic_id: 0,
                created_revision: 1,
            },
            create: Box::new(create_topic("payments", 2)),
            retention: ShadowRetention::default(),
            geo_mode: GeoMode::Geo,
            origin_tiers: false,
            published: false,
        },
    );

    let changes = decoded(&committed);
    let [WireMetadataChange::TopicCreated(body)] = changes.as_slice() else {
        panic!("one topic created: {changes:?}");
    };
    let WireChangeOptions::Readable { derived, .. } = &body.options else {
        panic!("readable options: {:?}", body.options);
    };
    let reported = |key: &[u8]| {
        derived
            .iter()
            .find(|entry| entry.key == key)
            .map(|entry| entry.value)
    };
    assert_eq!(reported(b"topic_type"), Some(&b"geo"[..]));
    assert_eq!(
        reported(b"partition_resize_policy"),
        Some(&b"grow_only"[..])
    );
}

#[test]
fn given_equal_stream_patch_when_applying_should_record_nothing() {
    let harness = Harness::new();
    harness.commit(
        ROOT_CALLER,
        Operation::CreateStream,
        &create_stream("orders"),
    );

    let committed = harness.commit(
        ROOT_CALLER,
        Operation::UpdateStreamResolved,
        &UpdateStreamResolvedRequest {
            stream_id: WireIdentifier::numeric(0),
            name: Some(name("orders")),
            explicit_options: WireOptions::empty(),
            derived_options: WireOptions::empty(),
        },
    );

    assert_eq!(committed, NO_CHANGES);
}

#[test]
fn given_stream_rename_when_applying_should_record_stream_updated_with_values_after_it() {
    let harness = Harness::new();
    harness.commit(
        ROOT_CALLER,
        Operation::CreateStream,
        &create_stream("orders"),
    );

    let committed = harness.commit(
        ROOT_CALLER,
        Operation::UpdateStreamResolved,
        &UpdateStreamResolvedRequest {
            stream_id: WireIdentifier::numeric(0),
            name: Some(name("invoices")),
            explicit_options: WireOptions::empty(),
            derived_options: WireOptions::empty(),
        },
    );

    let stream = harness.stream(0);
    assert_eq!(
        decoded(&committed),
        [WireMetadataChange::StreamUpdated(
            stream_body(&stream).expect("valid stream")
        )]
    );
    assert_eq!(stream.name.as_ref(), "invoices");
}

#[test]
fn given_rewrap_when_kek_fingerprint_changes_should_record_stream_updated_without_actor() {
    let harness = Harness::new();
    let old = key_context(OLD_CONFIG_KEY, &[]);
    let rotated = key_context(NEW_CONFIG_KEY, &[OLD_CONFIG_KEY]);
    let stored = WrapSet::from(
        old.wrap(
            &StreamEncryptionKey::try_from([3u8; 32].as_slice()).expect("valid key"),
            StreamKeyOrigin::Server,
        )
        .expect("wrap"),
    );
    harness.commit(
        ROOT_CALLER,
        Operation::CreateStream,
        &encrypted_stream("vault", &stored),
    );
    let before = stream_body(&harness.stream(0)).expect("valid stream");
    let rewrapped = rotated
        .target_set(&stored)
        .expect("rewrap")
        .expect("rotation changes the set");

    let committed = harness.commit(
        SERVER,
        Operation::RewrapStreamKeys,
        &RewrapStreamKeysRequest {
            entries: vec![RewrapStreamKeyEntry {
                stream_id: 0,
                created_op: harness.stream(0).created_op,
                key_fingerprint: stored
                    .key_fingerprint_bytes()
                    .try_into()
                    .expect("fingerprint width"),
                wrap_set: Bytes::copy_from_slice(rewrapped.as_ref()),
            }],
        },
    );

    let after = stream_body(&harness.stream(0)).expect("valid stream");
    assert_ne!(before.options, after.options, "the KEK fingerprint moved");
    assert_eq!(actors(&committed), [None]);
    assert_eq!(
        decoded(&committed),
        [WireMetadataChange::StreamUpdated(after)]
    );
    for body in committed.iter().map(|change| &change.body) {
        assert!(!contains(body, stored.as_ref()));
        assert!(!contains(body, rewrapped.as_ref()));
    }
}

#[test]
fn given_rewrap_entry_that_changes_nothing_when_applying_should_record_nothing() {
    let harness = Harness::new();
    let old = key_context(OLD_CONFIG_KEY, &[]);
    let stored = WrapSet::from(
        old.wrap(
            &StreamEncryptionKey::try_from([3u8; 32].as_slice()).expect("valid key"),
            StreamKeyOrigin::Server,
        )
        .expect("wrap"),
    );
    harness.commit(
        ROOT_CALLER,
        Operation::CreateStream,
        &encrypted_stream("vault", &stored),
    );

    let committed = harness.commit(
        SERVER,
        Operation::RewrapStreamKeys,
        &RewrapStreamKeysRequest {
            entries: vec![RewrapStreamKeyEntry {
                stream_id: 0,
                created_op: harness.stream(0).created_op,
                key_fingerprint: stored
                    .key_fingerprint_bytes()
                    .try_into()
                    .expect("fingerprint width"),
                wrap_set: Bytes::copy_from_slice(stored.as_ref()),
            }],
        },
    );

    assert_eq!(committed, NO_CHANGES);
}

#[test]
fn given_stream_without_partitions_when_deleting_should_record_stream_deleted_at_once() {
    let harness = Harness::new();
    harness.commit(
        ROOT_CALLER,
        Operation::CreateStream,
        &create_stream("orders"),
    );
    let stream = harness.stream(0);

    let committed = harness.commit(
        ROOT_CALLER,
        Operation::DeleteStream,
        &DeleteStreamRequest {
            stream_id: WireIdentifier::numeric(0),
        },
    );

    assert_eq!(
        decoded(&committed),
        [WireMetadataChange::StreamDeleted(WireStreamDeletedBody {
            key: WireStreamKey::from(&stream),
            created_at: stream.created_at.as_micros(),
            name: name("orders"),
            requested_op: None,
        })]
    );
}

#[test]
fn given_stream_delete_with_grants_when_applying_should_record_permission_updates_in_user_order() {
    let harness = Harness::new();
    harness.commit(
        ROOT_CALLER,
        Operation::CreateStream,
        &create_stream("orders"),
    );
    harness.commit(
        ROOT_CALLER,
        Operation::CreateStream,
        &create_stream("audit"),
    );
    for (username, streams) in [("alice", vec![0, 1]), ("bob", vec![0]), ("carol", vec![1])] {
        harness.commit(
            ROOT_CALLER,
            Operation::CreateUser,
            &create_user(username, Some(stream_grants(&streams))),
        );
    }

    let committed = harness.commit(
        ROOT_CALLER,
        Operation::DeleteStream,
        &DeleteStreamRequest {
            stream_id: WireIdentifier::numeric(0),
        },
    );

    let records = decoded(&committed);
    assert_eq!(records.len(), 3);
    assert!(matches!(records[0], WireMetadataChange::StreamDeleted(_)));
    for (record, user_id) in records[1..].iter().zip([ALICE, BOB]) {
        let user = harness.user(user_id);
        assert_eq!(
            *record,
            WireMetadataChange::UserPermissionsUpdated(WireUserPermissionsBody {
                key: WireUserKey::from(&user),
                username: name(&user.username),
                permissions: user.permissions.as_deref().map(permissions_to_wire),
                reason: WirePermissionsUpdatedReason::ResourceDeleted,
            })
        );
    }
    assert_eq!(actors(&committed), [Some(ROOT); 3]);
}

fn key_context(key: &str, previous: &[&str]) -> ServerKeyContext {
    let previous: Vec<String> = previous.iter().map(|key| (*key).to_owned()).collect();
    ServerKeyContext::from_config(key, &previous, true).expect("valid key")
}

fn encrypted_stream(stream_name: &str, set: &WrapSet) -> CreateStreamRequest {
    let mut options = ResourceOptions::new();
    options.insert(
        HeaderKey::from(OptionKey::EncryptionKeyWrapped),
        OptionValue::explicit(HeaderValue::try_from(set.as_ref()).expect("valid set")),
    );
    CreateStreamRequest {
        name: name(stream_name),
        options: resource_options_to_wire(&options, OptionsProvenance::All).expect("encodable"),
    }
}
