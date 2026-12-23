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

#![expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for \
              each step"
)]

use super::*;
use crate::impls::metadata::IggySnapshot;
use crate::stm::ApplyContext;
use crate::stm::activation::{ActivationBarrier, SOURCE_RELEASE_LEVEL, TARGET_RELEASE_LEVEL};
use crate::stm::cluster::ClusterState;
use crate::stm::cluster::tests::{
    EXPIRES_US, admission_request, apply_at, cancel, client, cut, endpoint, learner_fixture,
    movable, move_partition, promote, reply, report, resolved_request,
};
use crate::stm::cluster::{BootstrapPhase, MovePhase, MoveRecord, StoredConfiguration};
use crate::stm::consumer_group::ConsumerGroupSnapshot;
use crate::stm::lifecycle::LifecycleIntent;
use crate::stm::result::ApplyReply;
use crate::stm::segment::StreamSegmentRef;
use crate::stm::shadow::RetiredOrigin;
use crate::stm::stamped_slab::WITHOUT_OP;
use crate::stm::store_duties::{StoreClaim, StoreDuties, StoreRelease};
use crate::stm::stream::{
    PartitionSnapshot, StatsSnapshot, StreamSnapshot, Streams, StreamsInner, StreamsSnapshot,
    TopicSnapshot,
};
use crate::stm::user::{PersonalAccessTokenSnapshot, UserSnapshot, Users};
use iggy_binary_protocol::primitives::cluster::PartitionStoreBlocker;
use iggy_binary_protocol::requests::cluster::{
    BindClusterNodeRequest, ReportClusterTransitionRequest, WireClusterAction,
};
use iggy_common::defaults::DEFAULT_ROOT_USER_ID;
use iggy_common::{
    Durability, HeaderKey, HeaderValue, IggyTimestamp, MigrationOpening, OptionKey, OptionValue,
    ResourceOptions, StorageIncarnation,
};
use server_common::sharding::{IggyNamespace, METADATA_GROUP};
use std::collections::BTreeMap;
use std::error::Error as _;

const LISTED_SEGMENT: StreamSegmentRef = StreamSegmentRef {
    id: 4,
    run: 3,
    len: 64,
    checksum: 0x5eed,
};
const LOCAL_CLUSTER: u128 = 0x44;
const MIGRATION_ID: u128 = 0x11;
const SIGNING_SEED: [u8; 32] = [13; 32];
const TARGET_CLUSTER: u128 = 0x33;

#[test]
fn test_metadata_snapshot_roundtrip() {
    let snapshot = MetadataSnapshot::new(42);

    let encoded = snapshot.encode().unwrap();
    let decoded = MetadataSnapshot::decode(&encoded).unwrap();

    assert_eq!(decoded.sequence_number, 42);
    assert_eq!(decoded.version, SNAPSHOT_FORMAT_VERSION);
    assert_eq!(decoded.writer_release, SNAPSHOT_WRITER_RELEASE);
    assert!(decoded.users.is_none());
    assert!(decoded.streams.is_none());
    assert!(decoded.client_table.is_none());
}

/// The checkpoint goldens always hold a streams section, so this pins the
/// encoding of a capture without one.
#[test]
fn given_a_capture_without_state_machines_when_encoding_should_write_the_snapshot_bytes() {
    const CREATED_AT: u64 = 1_700_000_000_000_000;
    let mut expected = MetadataSnapshot::new(7);
    expected.created_at = CREATED_AT;
    let mut encoder = MetadataCapture::create(&(), 7, CREATED_AT, None)
        .unwrap()
        .into_encoder();

    let mut bytes = Vec::new();
    while encoder.encode_next(&mut bytes).unwrap() {}

    assert_eq!(bytes, expected.encode().unwrap());
}

/// A client table encodes one slot a step, with the bytes of the derived
/// encoding, so a full table does not land in one chunk of the writer.
#[test]
fn given_a_capture_with_client_slots_when_encoding_should_write_the_snapshot_bytes_a_slot_a_step() {
    const CREATED_AT: u64 = 1_700_000_000_000_000;
    const SLOTS: u32 = 3;
    let slots: Vec<_> = (0..SLOTS)
        .map(|slot| {
            let entry = consensus::ClientEntrySnapshot {
                bind_verifier: [u8::try_from(slot).unwrap(); 32],
                ended_op: (slot == 1).then_some(9),
                client_id: u128::from(slot) + 1,
                epoch: 2,
                user_id: slot,
                token_id: 1,
                watermark: 5,
                reply: vec![0x80; 300],
            };
            (slot * 2, entry)
        })
        .collect();
    let slots_bytes = rmp_serde::to_vec(&slots).unwrap().len();
    let client_table = consensus::ClientTableSnapshot { capacity: 8, slots };
    let mut expected = MetadataSnapshot::new(7);
    expected.created_at = CREATED_AT;
    expected.client_table = Some(client_table.clone());
    let mut capture = MetadataCapture::create(&(), 7, CREATED_AT, None).unwrap();
    capture.client_table = Some(client_table);
    let mut encoder = capture.into_encoder();

    let mut bytes = Vec::new();
    let mut largest_step = 0;
    loop {
        let before = bytes.len();
        let more = encoder.encode_next(&mut bytes).unwrap();
        largest_step = largest_step.max(bytes.len() - before);
        if !more {
            break;
        }
    }

    assert_eq!(bytes, expected.encode().unwrap());
    assert!(
        largest_step < slots_bytes / 2,
        "a step of {largest_step} bytes holds more than one of the {SLOTS} slots"
    );
}

/// The users section encodes one entry a step, with the bytes of the
/// derived encoding, so the user list does not land in one chunk of the
/// writer.
#[test]
fn given_a_capture_with_users_when_encoding_should_write_the_snapshot_bytes_an_entry_a_step() {
    use crate::stm::user::{PermissionerSnapshot, PersonalAccessTokenSnapshot, UsersSnapshot};

    const CREATED_AT: u64 = 1_700_000_000_000_000;
    // Above 15 entries a msgpack array takes the long form of its header.
    const USERS: u32 = 20;
    let ids = || 0..USERS;
    let users = UsersSnapshot {
        items: ids()
            .map(|id| {
                let user = user_snapshot_fixture(id, &format!("user-{id}"), "hash");
                (id as usize, user)
            })
            .collect(),
        personal_access_tokens: ids()
            .map(|id| {
                let token = PersonalAccessTokenSnapshot {
                    user_id: id,
                    name: format!("token-{id}"),
                    token: format!("secret-{id}"),
                    expiry_at: (id % 2 == 0).then(|| IggyTimestamp::from(u64::from(id))),
                    id: u64::from(id) + 1,
                };
                (id, vec![(token.name.clone(), token)])
            })
            .collect(),
        // As `Users::to_snapshot` writes it, apart from one list that pins
        // the place of the section.
        permissioner: PermissionerSnapshot {
            users_permissions: Vec::new(),
            users_streams_permissions: Vec::new(),
            users_that_can_poll_messages_from_all_streams: vec![7],
            users_that_can_send_messages_to_all_streams: Vec::new(),
            users_that_can_poll_messages_from_specific_streams: Vec::new(),
            users_that_can_send_messages_to_specific_streams: Vec::new(),
        },
        grants_by_creation: ahash::AHashMap::new(),
    };
    let users_bytes = rmp_serde::to_vec(&users.items).unwrap().len();
    let mut expected = MetadataSnapshot::new(7);
    expected.created_at = CREATED_AT;
    expected.users = Some(users.clone());
    let mut capture = MetadataCapture::create(&(), 7, CREATED_AT, None).unwrap();
    capture.users = Some(users);
    let mut encoder = capture.into_encoder();

    let mut bytes = Vec::new();
    let mut largest_step = 0;
    loop {
        let before = bytes.len();
        let more = encoder.encode_next(&mut bytes).unwrap();
        largest_step = largest_step.max(bytes.len() - before);
        if !more {
            break;
        }
    }

    assert_eq!(bytes, expected.encode().unwrap());
    assert!(
        largest_step < users_bytes / 4,
        "a step of {largest_step} bytes holds more than one of the {USERS} users"
    );
}

#[test]
fn encoded_shape_is_pinned_to_the_format_version() {
    // The gate is only as good as the discipline that bumps it, and nothing else
    // fails when a field is appended and the bump is forgotten. msgpack encodes
    // positionally, so the element count is the shape's fingerprint: pinning it
    // turns "shape changed, version did not" into a failing test rather than an
    // operator's boot reading one field's bytes as another's. Changing either
    // number is the reminder to change the other.
    const FIELD_COUNT: u32 = 8;
    const PINNED_VERSION: u32 = 25;

    let encoded = MetadataSnapshot::new(0).encode().unwrap();
    let mut cursor = encoded.as_slice();
    assert_eq!(
        rmp::decode::read_array_len(&mut cursor).unwrap(),
        FIELD_COUNT,
        "MetadataSnapshot's field count changed; bump SNAPSHOT_FORMAT_VERSION with it"
    );
    assert_eq!(
        SNAPSHOT_FORMAT_VERSION, PINNED_VERSION,
        "SNAPSHOT_FORMAT_VERSION moved; confirm the shape or invariants changed with it"
    );
}

#[test]
fn nested_snapshot_shapes_are_pinned_too() {
    // The top-level count above is blind to everything under it, which is how
    // `TopicSnapshot` once swapped a removed field for an added one and kept
    // the same element count: a version 2 file then decoded field-by-field
    // one position out of place instead of failing. The types the STM
    // actually grows need their own pins.
    assert_client_table_shapes();
    assert_stream_shapes();
    assert_cluster_shapes();
    assert_move_and_transition_shapes();
    assert_segment_and_user_shapes();
}

fn assert_client_table_shapes() {
    const CLIENT_ENTRY_FIELD_COUNT: u32 = 8;
    // Version 4 appended `fences`; it is defaulted on read, which is what
    // keeps version 3 readable, so a further append here needs the same
    // treatment or a bump.
    const CLIENT_TABLE_FIELD_COUNT: u32 = 2;

    let client_table = consensus::ClientTableSnapshot {
        slots: Vec::new(),
        capacity: 4,
    };
    let mut cursor = rmp_serde::to_vec(&client_table).unwrap();
    assert_eq!(
        rmp::decode::read_array_len(&mut cursor.as_slice()).unwrap(),
        CLIENT_TABLE_FIELD_COUNT,
        "ClientTableSnapshot's field count changed; default the new field or bump the version"
    );
    cursor.clear();

    let client_entry = consensus::ClientEntrySnapshot {
        bind_verifier: [0; 32],
        ended_op: None,
        client_id: 0,
        epoch: 0,
        user_id: 0,
        token_id: 0,
        watermark: 0,
        reply: Vec::new(),
    };
    let encoded = rmp_serde::to_vec(&client_entry).unwrap();
    assert_eq!(
        rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
        CLIENT_ENTRY_FIELD_COUNT,
        "ClientEntrySnapshot's field count changed; bump SNAPSHOT_FORMAT_VERSION with it"
    );
}

fn assert_stream_shapes() {
    const TOPIC_FIELD_COUNT: u32 = 12;
    const STREAM_FIELD_COUNT: u32 = 8;
    const STREAMS_FIELD_COUNT: u32 = 8;
    // Version 5 appended `created_view` the same way. Version 10 dropped
    // `purge_generation` from the middle, which no default can cover.
    // `members`, `retirement_debt_op` and `created_op` are appended with
    // defaults, and so are the four configuration fields of version 24.
    const PARTITION_FIELD_COUNT: u32 = 13;

    let topic = TopicSnapshot {
        id: 0,
        name: String::new(),
        created_at: IggyTimestamp::default(),
        stats: StatsSnapshot {
            size_bytes: 0,
            messages_count: 0,
            segments_count: 0,
        },
        partitions: Vec::new(),
        consumer_groups: Vec::new(),
        next_consumer_group_id: 0,
        options: ResourceOptions::new(),
        consumer_group_catalog_op: 0,
        created_op: 0,
        shadow: None,
        recovered_from: None,
    };
    let encoded = rmp_serde::to_vec(&topic).unwrap();
    assert_eq!(
        rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
        TOPIC_FIELD_COUNT,
        "TopicSnapshot's field count changed; bump SNAPSHOT_FORMAT_VERSION with it"
    );

    let partition = PartitionSnapshot {
        id: 0,
        consensus_group_id: 0,
        created_at: IggyTimestamp::default(),
        created_revision: 0,
        deleted_up_to_offset: 0,
        created_view: 0,
        members: Vec::new(),
        retirement_debt_op: 0,
        created_op: 0,
        configuration_epoch: 0,
        incarnations: Vec::new(),
        epoch_view: 0,
        transition: None,
        first_offset_deleted: false,
    };
    let encoded = rmp_serde::to_vec(&partition).unwrap();
    assert_eq!(
        rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
        PARTITION_FIELD_COUNT,
        "PartitionSnapshot's field count changed; default the new field or bump the version"
    );

    let stream = StreamSnapshot {
        id: 0,
        name: String::new(),
        created_at: IggyTimestamp::default(),
        stats: StatsSnapshot {
            size_bytes: 0,
            messages_count: 0,
            segments_count: 0,
        },
        topics: Vec::new(),
        options: ResourceOptions::new(),
        created_op: 0,
        shadow: None,
    };
    let encoded = rmp_serde::to_vec(&stream).unwrap();
    assert_eq!(
        rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
        STREAM_FIELD_COUNT,
        "StreamSnapshot's field count changed; bump SNAPSHOT_FORMAT_VERSION with it"
    );

    let streams = StreamsSnapshot {
        items: vec![(0, stream)],
        revision: 1,
        namespace_revision: 1,
        lifecycle_intents: std::collections::BTreeMap::default(),
        retired_origins: std::collections::BTreeMap::default(),
        cluster: ClusterState::default(),
        segments: Vec::new(),
        predecessors: std::collections::BTreeSet::new(),
        restored_revision: None,
    };
    let encoded = rmp_serde::to_vec(&streams).unwrap();
    assert_eq!(
        rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
        STREAMS_FIELD_COUNT,
        "StreamsSnapshot's field count changed; bump SNAPSHOT_FORMAT_VERSION with it"
    );
}

fn assert_cluster_shapes() {
    const CLUSTER_FIELD_COUNT: u32 = 9;
    const STORE_DUTIES_FIELD_COUNT: u32 = 2;
    const STORE_CLAIM_FIELD_COUNT: u32 = 4;
    const STORE_RELEASE_FIELD_COUNT: u32 = 2;
    const ADMISSION_FIELD_COUNT: u32 = 12;
    const REQUEST_FIELD_COUNT: u32 = 2;

    let cluster = admitted_cluster();
    let encoded = rmp_serde::to_vec(&cluster).unwrap();
    assert_eq!(
        rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
        CLUSTER_FIELD_COUNT,
        "ClusterState's field count changed; bump SNAPSHOT_FORMAT_VERSION with it"
    );
    let store = stored_duties();
    for (encoded, count, name) in [
        (
            rmp_serde::to_vec(&store).unwrap(),
            STORE_DUTIES_FIELD_COUNT,
            "StoreDuties",
        ),
        (
            rmp_serde::to_vec(&store.claim).unwrap(),
            STORE_CLAIM_FIELD_COUNT,
            "StoreClaim",
        ),
        (
            rmp_serde::to_vec(&store.releases[&1]).unwrap(),
            STORE_RELEASE_FIELD_COUNT,
            "StoreRelease",
        ),
    ] {
        assert_eq!(
            rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
            count,
            "{name}'s field count changed, bump SNAPSHOT_FORMAT_VERSION with it"
        );
    }
    let mut admission = cluster.admissions[&40].clone();
    admission.endpoint.tcp = 1;
    admission.endpoint.quic = 2;
    admission.endpoint.http = 3;
    admission.endpoint.websocket = 4;
    admission.endpoint.replica = 5;
    let encoded = rmp_serde::to_vec(&admission).unwrap();
    assert_eq!(encoded, [
        b"\x9c(\xc4\x10\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x07\x03\x97\xa6joiner\xa810" as &[u8],
        b".0.0.9\x01\x02\x03\x04\x05\xc0\xd9@6b6b6b6b6b6b6b6b6b" as &[u8],
        b"6b6b6b6b6b6b6b6b6b6b6b6b6b6b6b6b" as &[u8],
        b"6b6b6b6b6b6b6b\xd9 ffffffffffffffff" as &[u8],
        b"fffffffffffffffd\xcd\x03\xe8\xce\x00\x1e\x84\x80)\xa5Bound" as &[u8],
        b"\xdc\x00\x20" as &[u8],
        &[11; 32],
    ].concat());
    assert_eq!(
        rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
        ADMISSION_FIELD_COUNT,
        "AdmissionRecord's field count changed; bump SNAPSHOT_FORMAT_VERSION with it"
    );
    let encoded = rmp_serde::to_vec(&cluster.requests[&7]).unwrap();
    assert_eq!(
        rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
        REQUEST_FIELD_COUNT,
        "RequestRecord's field count changed; bump SNAPSHOT_FORMAT_VERSION with it"
    );
    let states: Vec<Vec<u8>> = cluster
        .admissions
        .values()
        .map(|admission| rmp_serde::to_vec(&admission.state).unwrap())
        .collect();
    assert_eq!(
        states,
        [&b"\xa9Cancelled"[..], b"\xa5Bound", b"\xa7Pending"],
        "AdmissionState writes its variant names, so renaming one needs a SNAPSHOT_FORMAT_VERSION bump"
    );
}

fn assert_move_and_transition_shapes() {
    const METADATA_TRANSITION_FIELD_COUNT: u32 = 9;
    const MOVE_FIELD_COUNT: u32 = 18;
    const STORED_CONFIGURATION_FIELD_COUNT: u32 = 3;

    let mut moving = movable();
    reply_ok(&move_partition(&mut moving, 20, 0, &[0, 1, 3], 3));
    let record = &moving.cluster.moves[&20];
    let encoded = rmp_serde::to_vec(record).unwrap();
    assert_eq!(
        rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
        MOVE_FIELD_COUNT,
        "MoveRecord's field count changed, so bump SNAPSHOT_FORMAT_VERSION with it"
    );
    let encoded = rmp_serde::to_vec(&record.target).unwrap();
    assert_eq!(
        rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
        STORED_CONFIGURATION_FIELD_COUNT,
        "StoredConfiguration's field count changed, so bump SNAPSHOT_FORMAT_VERSION with it"
    );
    let phases: Vec<Vec<u8>> = [
        MovePhase::Staging,
        MovePhase::Cancelling,
        MovePhase::CutCommitted {
            cut_op: 1,
            cut_checksum: 2,
            cut_view: 3,
            target_view: 4,
        },
        MovePhase::Confirmed {
            cut_op: 1,
            cut_checksum: 2,
            target_view: 4,
            confirm_op: 2,
        },
        MovePhase::Completed,
        MovePhase::Abandoned,
    ]
    .iter()
    .map(|phase| rmp_serde::to_vec(phase).unwrap())
    .collect();
    assert_eq!(
        phases,
        [
            &b"\xa7Staging"[..],
            b"\xaaCancelling",
            b"\x81\xacCutCommitted\x94\x01\xc4\x10\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x02\x03\x04",
            b"\x81\xa9Confirmed\x94\x01\xc4\x10\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x02\x04\x02",
            b"\xa9Completed",
            b"\xa9Abandoned",
        ],
        "MovePhase writes its variant names, so renaming one needs a SNAPSHOT_FORMAT_VERSION bump"
    );
    let mut growing = learner_fixture();
    reply_ok(&promote(&mut growing, 20, &[3], 0));
    let encoded = rmp_serde::to_vec(&growing.cluster.metadata_transitions[&20]).unwrap();
    assert_eq!(
        rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
        METADATA_TRANSITION_FIELD_COUNT,
        "MetadataTransitionRecord's field count changed, so bump SNAPSHOT_FORMAT_VERSION with it"
    );
    let phases: Vec<Vec<u8>> = [
        BootstrapPhase::Authorized,
        BootstrapPhase::Cut {
            cut_op: 1,
            cut_view: 3,
            target_view: 4,
        },
        BootstrapPhase::Confirmed {
            cut_op: 1,
            target_view: 4,
            confirm_op: 2,
        },
        BootstrapPhase::Cancelled,
    ]
    .iter()
    .map(|phase| rmp_serde::to_vec(phase).unwrap())
    .collect();
    assert_eq!(
        phases,
        [
            &b"\xa7Staging"[..],
            b"\x81\xacCutCommitted\x93\x01\x03\x04",
            b"\x81\xa9Confirmed\x93\x01\x04\x02",
            b"\xa9Cancelled",
        ],
        "BootstrapPhase writes its variant names, so renaming one needs a SNAPSHOT_FORMAT_VERSION bump"
    );
}

fn assert_segment_and_user_shapes() {
    const SEGMENT_REF_FIELD_COUNT: u32 = 4;
    const USER_FIELD_COUNT: u32 = 8;
    const PERSONAL_ACCESS_TOKEN_FIELD_COUNT: u32 = 5;

    let encoded = rmp_serde::to_vec(&LISTED_SEGMENT).unwrap();
    assert_eq!(
        rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
        SEGMENT_REF_FIELD_COUNT,
        "StreamSegmentRef's field count changed; bump SNAPSHOT_FORMAT_VERSION with it"
    );

    let user = crate::stm::user::UserSnapshot {
        id: 0,
        username: String::new(),
        password_hash: String::new(),
        status: iggy_common::UserStatus::Active,
        created_at: IggyTimestamp::default(),
        access_revision: 0,
        permissions: None,
        options: ResourceOptions::new(),
    };
    let encoded = rmp_serde::to_vec(&user).unwrap();
    assert_eq!(
        rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
        USER_FIELD_COUNT,
        "UserSnapshot's field count changed; bump SNAPSHOT_FORMAT_VERSION with it"
    );

    let token = PersonalAccessTokenSnapshot {
        user_id: 0,
        name: String::new(),
        token: String::new(),
        expiry_at: None,
        id: 0,
    };
    let encoded = rmp_serde::to_vec(&token).unwrap();
    assert_eq!(
        rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
        PERSONAL_ACCESS_TOKEN_FIELD_COUNT,
        "PersonalAccessTokenSnapshot's field count changed; bump SNAPSHOT_FORMAT_VERSION with it"
    );
}

#[test]
fn given_invalid_access_revision_when_decoding_a_checkpoint_should_refuse() {
    let users = Users::default();
    users.ensure_root_user("root", "hash");
    for revision in [0, 6] {
        let mut snapshot = MetadataSnapshot::new(5);
        let mut section = users.to_snapshot();
        section.items[0].1.access_revision = revision;
        snapshot.users = Some(section);
        assert!(matches!(
            MetadataSnapshot::decode(&snapshot.encode().unwrap()),
            Err(SnapshotError::InvalidState(_))
        ));
    }
}

#[test]
fn given_conflicting_token_names_when_restoring_a_checkpoint_should_refuse() {
    let users = Users::default();
    users.ensure_root_user("root", "hash");
    let entry = |id| {
        let name = "build".to_owned();
        (
            name.clone(),
            PersonalAccessTokenSnapshot {
                user_id: 0,
                name,
                token: format!("{id:064x}"),
                expiry_at: None,
                id,
            },
        )
    };
    for buckets in [
        vec![(0, vec![entry(2), entry(3)])],
        vec![(0, vec![entry(2)]), (0, vec![entry(3)])],
    ] {
        let mut section = users.to_snapshot();
        section.personal_access_tokens = buckets;
        let mut snapshot = MetadataSnapshot::new(5);
        snapshot.users = Some(section);
        assert!(matches!(
            MetadataSnapshot::decode(&snapshot.encode().unwrap()),
            Err(SnapshotError::InvalidState(_))
        ));
    }
}

#[test]
fn a_build_decodes_what_it_writes() {
    // Exact-equality versioning makes this the one thing that could go wrong
    // silently: a stamp the writer picks and the reader rejects would refuse every
    // node its own snapshot on the next boot.
    let encoded = MetadataSnapshot::new(5).encode().unwrap();
    MetadataSnapshot::decode(&encoded).expect("a build must read its own snapshot");
}

#[test]
fn release_stamp_is_a_build_constant() {
    // Two replicas holding identical state must serialize identically, which a
    // per-node or per-write release stamp would break.
    assert_eq!(
        MetadataSnapshot::new(1).encode().unwrap(),
        MetadataSnapshot::new(1).encode().unwrap()
    );
}

#[test]
fn encoded_snapshot_leads_with_the_version_element() {
    // `peek_format_version` rests on this shape: a msgpack array (`rmp_serde`'s
    // compact struct encoding) whose first element is `version`. Switching to
    // `to_vec_named` would encode a map instead and silently blind the peek, so
    // pin it here.
    let encoded = MetadataSnapshot::new(3).encode().unwrap();
    assert_eq!(
        encoded[0] & 0xf0,
        0x90,
        "snapshot must encode as a msgpack fixarray"
    );
    assert_eq!(
        peek_format_version(&encoded),
        Some(SNAPSHOT_FORMAT_VERSION),
        "the first array element must be the format version"
    );
}

#[test]
fn given_encoded_snapshot_when_peeking_sequence_number_should_read_only_the_leading_fields() {
    let mut snapshot = MetadataSnapshot::new(u64::from(u32::MAX) + 7);
    snapshot.created_at = 1_700_000_000_000_000;
    let encoded = snapshot.encode().unwrap();
    let decoded = MetadataSnapshot::decode(&encoded).unwrap().sequence_number;
    assert_eq!(peek_sequence_number(&encoded).unwrap(), decoded);

    let leading_len = (0..=encoded.len())
        .find(|&len| peek_sequence_number(&encoded[..len]).is_ok())
        .unwrap();
    assert!(leading_len < encoded.len(), "the sections must not be read");
    assert_eq!(
        peek_sequence_number(&encoded[..leading_len]).unwrap(),
        decoded
    );
    for len in 0..leading_len {
        assert!(
            matches!(
                peek_sequence_number(&encoded[..len]),
                Err(SnapshotError::Deserialize(_))
            ),
            "a payload truncated to {len} bytes must not yield a sequence number"
        );
    }
}

#[test]
fn given_unreadable_layout_when_peeking_sequence_number_should_refuse_it() {
    let mut foreign = MetadataSnapshot::new(3);
    foreign.version = RELEASED_DISKS_SNAPSHOT_FORMAT_VERSION + 1;
    assert!(matches!(
        peek_sequence_number(&foreign.encode().unwrap()),
        Err(SnapshotError::UnsupportedFormatVersion { found, .. })
            if found == RELEASED_DISKS_SNAPSHOT_FORMAT_VERSION + 1
    ));

    // Two elements, then a value that a reader ignoring the length would take
    // for the sequence number.
    let mut short = rmp_serde::to_vec(&(SNAPSHOT_FORMAT_VERSION, 0u64)).unwrap();
    short.push(5);
    assert!(matches!(
        peek_sequence_number(&short),
        Err(SnapshotError::Deserialize(_))
    ));
}

#[test]
fn given_a_header_of_only_the_leading_fields_when_peeking_sequence_number_should_read_it() {
    let header = rmp_serde::to_vec(&(SNAPSHOT_FORMAT_VERSION, 0u64, 5u64)).unwrap();
    assert_eq!(peek_sequence_number(&header).unwrap(), 5);
}

#[test]
fn given_a_failure_with_a_cause_when_reading_its_source_should_return_the_cause() {
    let cause = || std::io::Error::other("disk gone");
    for error in [
        SnapshotError::Io(cause()),
        SnapshotError::Persist {
            stage: PersistStage::Rename,
            source: cause(),
        },
    ] {
        assert_eq!(
            error.source().map(ToString::to_string).as_deref(),
            Some("disk gone"),
            "{error}"
        );
    }
    assert!(SnapshotError::Truncated { size: 3 }.source().is_none());
}

#[test]
fn peek_format_version_ignores_bytes_that_are_not_a_snapshot() {
    assert_eq!(peek_format_version(&[]), None);
    // A msgpack string, not an array.
    assert_eq!(peek_format_version(&[0xa1, b'x']), None);
    // An array whose first element is not an unsigned integer.
    assert_eq!(peek_format_version(&[0x91, 0xc0]), None);
}

#[test]
fn given_change_log_above_the_snapshot_when_decoding_should_refuse_it() {
    let mut snapshot = MetadataSnapshot::new(9);
    snapshot.change_log.log_id = Some(1);
    snapshot.change_log.last_record_op = 10;
    let encoded = snapshot.encode().unwrap();

    assert!(matches!(
        MetadataSnapshot::decode(&encoded),
        Err(SnapshotError::InvalidState(_))
    ));
    snapshot.change_log.last_record_op = 9;
    let decoded = MetadataSnapshot::decode(&snapshot.encode().unwrap()).unwrap();
    assert_eq!(decoded.change_log, snapshot.change_log);
}

#[test]
fn decode_refuses_snapshots_without_durable_session_protection() {
    for version in 0..MIN_READABLE_SNAPSHOT_FORMAT_VERSION {
        let mut snapshot = MetadataSnapshot::new(9);
        snapshot.version = version;
        let bytes = snapshot.encode().unwrap();
        assert!(matches!(MetadataSnapshot::decode(&bytes),
            Err(SnapshotError::UnsupportedFormatVersion { found, .. }) if found == version));
    }
}

#[test]
fn given_independent_owner_generation_format_when_decoding_should_refuse_before_restore() {
    const INDEPENDENT_OWNER_GENERATION_FORMAT: u32 = 11;
    let mut snapshot = MetadataSnapshot::new(9);
    snapshot.version = INDEPENDENT_OWNER_GENERATION_FORMAT;
    let encoded = snapshot.encode().unwrap();
    assert!(matches!(
        MetadataSnapshot::decode(&encoded),
        Err(SnapshotError::UnsupportedFormatVersion { found, expected })
            if found == INDEPENDENT_OWNER_GENERATION_FORMAT && expected == RELEASED_DISKS_SNAPSHOT_FORMAT_VERSION
    ));
}

#[test]
fn given_format_fourteen_partition_when_decoding_should_default_the_appended_fields() {
    #[derive(Serialize)]
    struct FormatFourteenPartition {
        id: usize,
        consensus_group_id: u64,
        created_at: IggyTimestamp,
        created_revision: u64,
        deleted_up_to_offset: u64,
        created_view: u32,
    }
    let mut snapshot = MetadataSnapshot::new(9);
    snapshot.version = MIN_READABLE_SNAPSHOT_FORMAT_VERSION;
    assert!(MetadataSnapshot::decode(&snapshot.encode().unwrap()).is_ok());

    let encoded = rmp_serde::to_vec(&FormatFourteenPartition {
        id: 2,
        consensus_group_id: 3,
        created_at: IggyTimestamp::from(4),
        created_revision: 5,
        deleted_up_to_offset: 6,
        created_view: 7,
    })
    .unwrap();
    let decoded: PartitionSnapshot = rmp_serde::from_slice(&encoded).unwrap();
    assert_eq!((decoded.id, decoded.created_view), (2, 7));
    assert!(decoded.members.is_empty(), "stored on every node");
    assert_eq!(decoded.retirement_debt_op, 0);
    assert_eq!(decoded.created_op, 0);
}

#[test]
fn given_format_fifteen_stream_and_topic_when_decoding_should_read_them_as_this_clusters_own() {
    #[derive(Serialize)]
    struct FormatFifteenTopic {
        id: usize,
        name: String,
        created_at: IggyTimestamp,
        stats: StatsSnapshot,
        partitions: Vec<PartitionSnapshot>,
        consumer_groups: Vec<(u64, ConsumerGroupSnapshot)>,
        next_consumer_group_id: u64,
        options: ResourceOptions,
        consumer_group_catalog_op: u64,
        created_op: u64,
    }
    #[derive(Serialize)]
    struct FormatFifteenStream {
        id: usize,
        name: String,
        created_at: IggyTimestamp,
        stats: StatsSnapshot,
        topics: Vec<(usize, FormatFifteenTopic)>,
        options: ResourceOptions,
        created_op: u64,
    }
    let stats = || StatsSnapshot {
        size_bytes: 0,
        messages_count: 0,
        segments_count: 0,
    };
    let encoded = rmp_serde::to_vec(&FormatFifteenStream {
        id: 1,
        name: "orders".to_owned(),
        created_at: IggyTimestamp::from(2),
        stats: stats(),
        topics: vec![(
            0,
            FormatFifteenTopic {
                id: 0,
                name: "payments".to_owned(),
                created_at: IggyTimestamp::from(3),
                stats: stats(),
                partitions: Vec::new(),
                consumer_groups: Vec::new(),
                next_consumer_group_id: 0,
                options: ResourceOptions::new(),
                consumer_group_catalog_op: 4,
                created_op: 5,
            },
        )],
        options: ResourceOptions::new(),
        created_op: 6,
    })
    .unwrap();

    let decoded: StreamSnapshot = rmp_serde::from_slice(&encoded).unwrap();

    assert_eq!(decoded.created_op, 6);
    assert_eq!(decoded.shadow, None);
    assert_eq!(decoded.topics[0].1.created_op, 5);
    assert_eq!(decoded.topics[0].1.shadow, None);
}

#[test]
fn given_format_fourteen_snapshot_when_restoring_should_preserve_options_and_created_op() {
    const PREVIOUS_FORMAT: u32 = 13;
    let mut options = ResourceOptions::new();
    options.insert(
        HeaderKey::from(OptionKey::MessageExpiry),
        OptionValue::explicit(HeaderValue::from(60_000_000u64)),
    );
    options.insert(
        HeaderKey::from(OptionKey::MaxTopicSize),
        OptionValue::derived(HeaderValue::from(u64::MAX)),
    );
    let mut stream = stream_snapshot_fixture(
        3,
        "orders",
        StatsSnapshot {
            size_bytes: 0,
            messages_count: 0,
            segments_count: 0,
        },
    );
    stream.created_op = 41;
    stream.options = options.clone();
    let mut snapshot = MetadataSnapshot::new(50);
    snapshot.streams = Some(StreamsSnapshot {
        lifecycle_intents: std::collections::BTreeMap::default(),
        retired_origins: std::collections::BTreeMap::default(),
        cluster: ClusterState::default(),
        segments: Vec::new(),
        predecessors: std::collections::BTreeSet::new(),
        restored_revision: None,
        revision: 0,
        namespace_revision: 0,
        items: vec![(3, stream)],
    });

    let decoded = MetadataSnapshot::decode(&snapshot.encode().unwrap()).unwrap();
    let (_, restored) = &decoded.streams.as_ref().unwrap().items[0];
    assert_eq!(restored.created_op, 41);
    assert_eq!(restored.options, options);

    snapshot.version = PREVIOUS_FORMAT;
    assert!(matches!(
        MetadataSnapshot::decode(&snapshot.encode().unwrap()),
        Err(SnapshotError::UnsupportedFormatVersion { found, .. }) if found == PREVIOUS_FORMAT
    ));
}

/// A streams section with `items` and `segments`.
fn streams_section(
    items: Vec<(usize, StreamSnapshot)>,
    segments: Vec<StreamSegmentRef>,
) -> StreamsSnapshot {
    StreamsSnapshot {
        items,
        revision: 0,
        namespace_revision: 0,
        lifecycle_intents: BTreeMap::new(),
        retired_origins: BTreeMap::new(),
        cluster: ClusterState::default(),
        segments,
        predecessors: std::collections::BTreeSet::new(),
        restored_revision: None,
    }
}

fn inline_stream() -> (usize, StreamSnapshot) {
    let stats = StatsSnapshot {
        size_bytes: 0,
        messages_count: 0,
        segments_count: 0,
    };
    (3, stream_snapshot_fixture(3, "orders", stats))
}

#[test]
fn given_cluster_records_when_round_tripping_a_snapshot_should_keep_them() {
    let mut cluster = admitted_cluster();
    cluster.store = stored_duties();
    let mut snapshot = MetadataSnapshot::new(50);
    snapshot.streams = Some(StreamsSnapshot {
        cluster: cluster.clone(),
        ..StreamsSnapshot::default()
    });

    let decoded = MetadataSnapshot::decode(&snapshot.encode().unwrap()).unwrap();
    assert_eq!(decoded.version, SNAPSHOT_FORMAT_VERSION);
    assert_eq!(decoded.streams.unwrap().cluster, cluster);
}

/// The list is the last field, so a snapshot that has one writes the empty
/// fields before it and stamps format 31 so an earlier build reports
/// `UnsupportedFormatVersion` instead of a msgpack length mismatch.
#[test]
fn given_a_released_disk_when_round_tripping_a_snapshot_should_keep_it_behind_the_empty_fields() {
    const FIELDS_WITH_RELEASED_DISKS: u32 = 12;
    const PINNED_RELEASED_DISKS_VERSION: u32 = 31;
    const READ_BY_REVISION_21: std::ops::RangeInclusive<u32> = 21..=30;
    assert_eq!(
        RELEASED_DISKS_SNAPSHOT_FORMAT_VERSION,
        PINNED_RELEASED_DISKS_VERSION
    );

    let mut cluster = admitted_cluster();
    cluster.released_disks = std::collections::BTreeSet::from([
        (3, StorageIncarnation::from(0x13)),
        (4, StorageIncarnation::from(u128::MAX - 7)),
    ]);
    assert!(cluster.activation.is_empty());
    assert!(cluster.migration.is_empty());
    let encoded_cluster = rmp_serde::to_vec(&cluster).unwrap();
    assert_eq!(
        rmp::decode::read_array_len(&mut encoded_cluster.as_slice()).unwrap(),
        FIELDS_WITH_RELEASED_DISKS,
    );

    let mut inner = StreamsInner::new();
    inner.cluster = cluster.clone();
    let streams: Streams = inner.into();
    let capture = MetadataCapture::create(&streams, 50, 0, None).unwrap();
    assert_eq!(capture.version, PINNED_RELEASED_DISKS_VERSION);
    let snapshot = IggySnapshot::create(&streams, 50, 0).unwrap();
    assert_eq!(snapshot.snapshot().version, PINNED_RELEASED_DISKS_VERSION);
    let encoded = snapshot.encode().unwrap();
    assert_eq!(
        peek_format_version(&encoded),
        Some(PINNED_RELEASED_DISKS_VERSION)
    );
    assert!(!READ_BY_REVISION_21.contains(&PINNED_RELEASED_DISKS_VERSION));

    let decoded = MetadataSnapshot::decode(&encoded).unwrap();
    assert_eq!(decoded.version, PINNED_RELEASED_DISKS_VERSION);
    assert_eq!(decoded.streams.as_ref().unwrap().cluster, cluster);

    let mut unstamped = decoded.clone();
    unstamped.version = SNAPSHOT_FORMAT_VERSION;
    assert!(matches!(
        MetadataSnapshot::decode(&unstamped.encode().unwrap()),
        Err(SnapshotError::InvalidState(_))
    ));
    let mut missing = decoded;
    missing
        .streams
        .as_mut()
        .unwrap()
        .cluster
        .released_disks
        .clear();
    assert!(matches!(
        MetadataSnapshot::decode(&missing.encode().unwrap()),
        Err(SnapshotError::InvalidState(_))
    ));

    let (mut activated_inner, activated_op) = activated();
    let (mut migrating_inner, migrating_op) = migrating();
    for (name, inner, op) in [
        (
            "released disk after activation",
            &mut activated_inner,
            activated_op,
        ),
        (
            "released disk during migration",
            &mut migrating_inner,
            migrating_op,
        ),
    ] {
        let _inserted = inner
            .cluster
            .released_disks
            .insert((4, StorageIncarnation::from(u128::MAX - 7)));
        let expected_cluster = inner.cluster.clone();
        let streams: Streams = inner.clone().into();
        let capture = MetadataCapture::create(&streams, op, 0, None).expect("captured");
        assert_eq!(capture.version, PINNED_RELEASED_DISKS_VERSION, "{name}");
        let mut snapshot = IggySnapshot::create(&streams, op, 0).expect("snapshot");
        if !expected_cluster.migration.is_empty() {
            snapshot.snapshot_mut().change_log.log_id = Some(LOCAL_CLUSTER);
        }
        assert_eq!(
            snapshot.snapshot().version,
            PINNED_RELEASED_DISKS_VERSION,
            "{name}"
        );
        let decoded =
            MetadataSnapshot::decode(&snapshot.encode().expect("encodes")).expect("decodes");
        assert_eq!(decoded.streams.unwrap().cluster, expected_cluster, "{name}");
    }
}

#[test]
fn given_a_version_21_snapshot_when_decoding_should_read_an_empty_cluster_section() {
    // The version 21 shape: `StreamsSnapshot` without its trailing cluster field.
    #[derive(serde::Serialize)]
    struct StreamsVersion21 {
        items: Vec<(usize, StreamSnapshot)>,
        revision: u64,
        namespace_revision: u64,
        lifecycle_intents: std::collections::BTreeMap<u64, crate::stm::lifecycle::LifecycleIntent>,
        retired_origins: std::collections::BTreeMap<String, crate::stm::shadow::RetiredOrigin>,
    }
    #[derive(serde::Serialize)]
    struct SnapshotVersion21 {
        version: u32,
        created_at: u64,
        sequence_number: u64,
        users: Option<UsersSnapshot>,
        streams: Option<StreamsVersion21>,
        client_table: Option<consensus::ClientTableSnapshot>,
        change_log: ChangeLogSnapshot,
        writer_release: u32,
    }
    let written = SnapshotVersion21 {
        version: 21,
        created_at: 0,
        sequence_number: 3,
        users: None,
        streams: Some(StreamsVersion21 {
            items: Vec::new(),
            revision: 4,
            namespace_revision: 4,
            lifecycle_intents: std::collections::BTreeMap::new(),
            retired_origins: std::collections::BTreeMap::new(),
        }),
        client_table: None,
        change_log: MetadataSnapshot::new(3).change_log,
        writer_release: SNAPSHOT_WRITER_RELEASE,
    };

    let decoded = MetadataSnapshot::decode(&rmp_serde::to_vec(&written).unwrap()).unwrap();
    let streams = decoded.streams.unwrap();
    assert_eq!(decoded.version, 21);
    assert_eq!(streams.revision, 4);
    assert_eq!(streams.cluster, ClusterState::default());
}

#[test]
fn given_a_version_22_snapshot_when_decoding_should_read_no_moves_and_static_partitions() {
    // The version 22 shapes: `ClusterState` without static disks and
    // moves, `PartitionSnapshot` without its configuration.
    #[derive(serde::Serialize)]
    struct ClusterVersion22 {
        revision: u64,
        admissions: std::collections::BTreeMap<u64, crate::stm::cluster::AdmissionRecord>,
        requests: std::collections::BTreeMap<u128, crate::stm::cluster::RequestRecord>,
    }
    #[derive(serde::Serialize)]
    struct PartitionVersion22 {
        id: usize,
        consensus_group_id: u64,
        created_at: IggyTimestamp,
        created_revision: u64,
        deleted_up_to_offset: u64,
        created_view: u32,
        members: Vec<u8>,
        retirement_debt_op: u64,
        created_op: u64,
    }
    #[derive(serde::Serialize)]
    struct StreamsVersion22 {
        items: Vec<(usize, StreamSnapshot)>,
        revision: u64,
        namespace_revision: u64,
        lifecycle_intents: std::collections::BTreeMap<u64, crate::stm::lifecycle::LifecycleIntent>,
        retired_origins: std::collections::BTreeMap<String, crate::stm::shadow::RetiredOrigin>,
        cluster: ClusterVersion22,
        #[serde(skip_serializing_if = "Option::is_none")]
        segments: Option<Vec<StreamSegmentRef>>,
    }
    #[derive(serde::Serialize)]
    struct SnapshotVersion22 {
        version: u32,
        created_at: u64,
        sequence_number: u64,
        users: Option<UsersSnapshot>,
        streams: Option<StreamsVersion22>,
        client_table: Option<consensus::ClientTableSnapshot>,
        change_log: ChangeLogSnapshot,
        writer_release: u32,
    }
    let admitted = admitted_cluster();
    let mut written = SnapshotVersion22 {
        version: 22,
        created_at: 0,
        sequence_number: 50,
        users: None,
        streams: Some(StreamsVersion22 {
            items: Vec::new(),
            revision: 4,
            namespace_revision: 4,
            lifecycle_intents: std::collections::BTreeMap::new(),
            retired_origins: std::collections::BTreeMap::new(),
            segments: None,
            cluster: ClusterVersion22 {
                revision: admitted.revision,
                admissions: admitted.admissions.clone(),
                requests: admitted.requests.clone(),
            },
        }),
        client_table: None,
        change_log: MetadataSnapshot::new(50).change_log,
        writer_release: SNAPSHOT_WRITER_RELEASE,
    };

    let decoded = MetadataSnapshot::decode(&rmp_serde::to_vec(&written).unwrap()).unwrap();
    assert_eq!(decoded.version, 22);
    assert_eq!(decoded.streams.unwrap().cluster, admitted);

    written.version = 23;
    written.streams.as_mut().unwrap().segments = Some(vec![LISTED_SEGMENT]);
    let root = MetadataSnapshot::decode_root(&rmp_serde::to_vec(&written).unwrap()).unwrap();
    let streams = root.streams.unwrap();
    assert_eq!(streams.cluster, admitted);
    assert_eq!(streams.segments, [LISTED_SEGMENT]);

    let partition = PartitionVersion22 {
        id: 3,
        consensus_group_id: 7,
        created_at: IggyTimestamp::from(9),
        created_revision: 2,
        deleted_up_to_offset: 0,
        created_view: 5,
        members: vec![2, 0, 1],
        retirement_debt_op: 0,
        created_op: 4,
    };
    let decoded: PartitionSnapshot =
        rmp_serde::from_slice(&rmp_serde::to_vec(&partition).unwrap()).unwrap();
    assert_eq!(
        (
            decoded.members,
            decoded.configuration_epoch,
            decoded.incarnations,
            decoded.epoch_view,
            decoded.transition,
        ),
        (vec![2, 0, 1], 0, Vec::new(), 0, None)
    );
}

#[test]
fn given_a_cluster_section_without_metadata_voters_when_decoding_should_read_the_static_roster_as_voters()
 {
    // A `ClusterState` written before the metadata group's own
    // voters joined it as trailing fields.
    #[derive(serde::Serialize)]
    struct ClusterWithoutMetadataVoters {
        revision: u64,
        admissions: std::collections::BTreeMap<u64, crate::stm::cluster::AdmissionRecord>,
        requests: std::collections::BTreeMap<u128, crate::stm::cluster::RequestRecord>,
        static_bindings: std::collections::BTreeMap<u8, iggy_common::StorageIncarnation>,
        moves: std::collections::BTreeMap<u64, crate::stm::cluster::MoveRecord>,
    }
    let mut moving = movable();
    reply_ok(&move_partition(&mut moving, 20, 0, &[0, 1, 3], 3));
    let mut expected = moving.cluster.clone();
    expected.metadata_configuration = None;
    let written = ClusterWithoutMetadataVoters {
        revision: expected.revision,
        admissions: expected.admissions.clone(),
        requests: expected.requests.clone(),
        static_bindings: expected.static_bindings.clone(),
        moves: expected.moves.clone(),
    };

    let decoded: ClusterState =
        rmp_serde::from_slice(&rmp_serde::to_vec(&written).unwrap()).unwrap();
    assert_eq!(decoded, expected);
    assert_eq!(decoded.metadata_configuration(), None);
    assert_eq!(decoded.metadata_transition(), None);
}

#[test]
fn given_a_metadata_group_in_transition_when_round_tripping_should_keep_its_voters_and_record() {
    let mut growing = learner_fixture();
    reply_ok(&promote(&mut growing, 20, &[3], 0));
    let staged =
        iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest::MetadataStaged {
            operation_id: 20,
            node: 3,
            incarnation: 0x13,
        };
    reply_ok(&report(&mut growing, staged, 21));
    let cluster = growing.cluster.clone();
    let mut snapshot = MetadataSnapshot::new(21);
    Streams::from(growing).fill_snapshot(&mut snapshot).unwrap();

    let decoded = MetadataSnapshot::decode(&snapshot.encode().unwrap()).unwrap();
    let restored = &decoded.streams.as_ref().unwrap().cluster;
    assert_eq!(restored, &cluster);
    assert_eq!(
        restored.metadata_transition().map(|record| record.phase),
        Some(BootstrapPhase::Authorized)
    );
    let mut contradicting = decoded.clone();
    if let Some(streams) = contradicting.streams.as_mut() {
        streams
            .cluster
            .metadata_transitions
            .get_mut(&20)
            .unwrap()
            .staged_nodes = 0b1;
    }
    assert!(
        MetadataSnapshot::decode(&contradicting.encode().unwrap()).is_err(),
        "a staged node the target does not promote refuses the snapshot"
    );
}

#[test]
fn given_a_partition_in_a_move_when_round_tripping_should_keep_both_and_refuse_either_without_the_other()
 {
    let mut inner = movable();
    reply_ok(&move_partition(&mut inner, 20, 0, &[0, 1, 3], 3));
    reply_ok(&report(&mut inner, cut(90, 5), 21));
    let cluster = inner.cluster.clone();
    let mut snapshot = MetadataSnapshot::new(21);
    Streams::from(inner).fill_snapshot(&mut snapshot).unwrap();

    let decoded = MetadataSnapshot::decode(&snapshot.encode().unwrap()).unwrap();
    let streams = decoded.streams.as_ref().unwrap();
    assert_eq!(streams.cluster, cluster);
    assert_eq!(
        streams.items[0].1.topics[0].1.partitions[0].transition,
        Some(20)
    );
    let restored: Streams = RestoreSnapshot::restore_snapshot(&decoded).unwrap();
    assert_eq!(
        restored.partition_move(IggyNamespace::new(0, 0, 0)),
        cluster.moves.get(&20).cloned()
    );

    let mut dangling = decoded.clone();
    dangling.streams.as_mut().unwrap().items[0].1.topics[0]
        .1
        .partitions[0]
        .transition = None;
    assert!(
        dangling.validate().is_err(),
        "a move in progress names no partition"
    );
    let mut unnamed = decoded;
    unnamed.streams.as_mut().unwrap().items[0].1.topics[0]
        .1
        .partitions[1]
        .transition = Some(20);
    assert!(
        unnamed.validate().is_err(),
        "a partition names another partition's move"
    );
}

#[test]
fn given_a_move_or_a_metadata_transition_when_checkpointing_should_stamp_format_28_on_both_writers()
{
    // Literals, so moving the stamp or what earlier releases read is a decision.
    const PINNED_MOVEMENT_VERSION: u32 = 28;
    const READ_BY_EARLIER_RELEASES: std::ops::RangeInclusive<u32> = 21..=27;
    assert_eq!(MOVEMENT_SNAPSHOT_FORMAT_VERSION, PINNED_MOVEMENT_VERSION);

    let mut moving = movable();
    reply_ok(&move_partition(&mut moving, 20, 0, &[0, 1, 3], 3));
    let mut cancelling = moving.clone();
    cancelling.cluster.moves.get_mut(&20).expect("move").phase = MovePhase::Cancelling;
    let mut cut_move = moving.clone();
    reply_ok(&report(&mut cut_move, cut(90, 5), 21));
    let mut growing = learner_fixture();
    reply_ok(&promote(&mut growing, 20, &[3], 0));
    let mut cancelled = growing.clone();
    reply_ok(&apply_at(&mut cancelled, &cancel(21, 20, 20), client(21)));
    assert_eq!(
        cancelled.cluster.metadata_transitions[&20].phase,
        BootstrapPhase::Cancelled
    );

    for (name, inner, op, expected) in [
        ("no move", learner_fixture(), 19, SNAPSHOT_FORMAT_VERSION),
        ("staging move", moving.clone(), 20, PINNED_MOVEMENT_VERSION),
        ("cancelling move", cancelling, 20, PINNED_MOVEMENT_VERSION),
        ("cut move", cut_move, 21, PINNED_MOVEMENT_VERSION),
        ("metadata transition", growing, 20, PINNED_MOVEMENT_VERSION),
        (
            "cancelled metadata transition",
            cancelled,
            21,
            PINNED_MOVEMENT_VERSION,
        ),
    ] {
        let cluster = inner.cluster.clone();
        let streams = Streams::from(inner);
        let capture = MetadataCapture::create(&streams, op, 0, None).expect("captured");
        assert_eq!(capture.version, expected, "{name}: capture writer");
        let snapshot = IggySnapshot::create(&streams, op, 0).expect("snapshot");
        assert_eq!(
            snapshot.snapshot().version,
            expected,
            "{name}: snapshot writer"
        );
        let encoded = snapshot.encode().expect("encodes");
        assert_eq!(peek_format_version(&encoded), Some(expected), "{name}");
        assert_eq!(
            READ_BY_EARLIER_RELEASES.contains(&expected),
            expected == SNAPSHOT_FORMAT_VERSION,
            "{name}: only a snapshot without movement records stays readable by earlier releases"
        );
        let decoded = MetadataSnapshot::decode(&encoded)
            .unwrap_or_else(|refused| panic!("{name}: {refused:?}"));
        assert_eq!(decoded.streams.expect("streams").cluster, cluster, "{name}");
    }

    let move_record = moving.cluster.moves[&20].clone();
    let (mut activated_move, activated_op) = activated();
    let (mut migrating_move, migrating_op) = migrating();
    for (name, inner, op, expected) in [
        (
            "move after an activation",
            &mut activated_move,
            activated_op,
            ACTIVATED_SNAPSHOT_FORMAT_VERSION,
        ),
        (
            "move during a migration",
            &mut migrating_move,
            migrating_op,
            MIGRATION_SNAPSHOT_FORMAT_VERSION,
        ),
    ] {
        let _absent = inner.cluster.moves.insert(20, move_record.clone());
        let streams = Streams::from(inner.clone());
        let capture = MetadataCapture::create(&streams, op, 0, None).expect("captured");
        assert_eq!(capture.version, expected, "{name}: capture writer");
        let snapshot = IggySnapshot::create(&streams, op, 0).expect("snapshot");
        assert_eq!(
            snapshot.snapshot().version,
            expected,
            "{name}: snapshot writer"
        );
    }
}

/// `MoveRecord` as formats 24 through 27 wrote it, before its two trailing fields.
#[derive(Serialize)]
struct MoveVersion27<'a> {
    operation_id: u64,
    request_id: u128,
    namespace: u64,
    partition_incarnation: u64,
    source: &'a StoredConfiguration,
    target: &'a StoredConfiguration,
    primary_node: u8,
    phase: MovePhase,
    acked_nodes: u32,
    released_nodes: u32,
    created_at_us: u64,
    updated_op: u64,
    staged_nodes: u32,
    store_checks: &'a BTreeMap<u8, Option<PartitionStoreBlocker>>,
}

impl<'a> From<&'a MoveRecord> for MoveVersion27<'a> {
    fn from(record: &'a MoveRecord) -> Self {
        Self {
            operation_id: record.operation_id,
            request_id: record.request_id,
            namespace: record.namespace,
            partition_incarnation: record.partition_incarnation,
            source: &record.source,
            target: &record.target,
            primary_node: record.primary_node,
            phase: record.phase,
            acked_nodes: record.acked_nodes,
            released_nodes: record.released_nodes,
            created_at_us: record.created_at_us,
            updated_op: record.updated_op,
            staged_nodes: record.staged_nodes,
            store_checks: &record.store_checks,
        }
    }
}

#[test]
fn given_a_move_written_by_formats_25_26_and_27_when_decoding_should_restore_it_with_the_appended_fields_empty()
 {
    const MOVE_FIELDS_OF_FORMAT_27: u32 = 14;
    const MOVE_FIELDS_OF_FORMAT_28: u32 = 18;

    let mut moving = movable();
    reply_ok(&move_partition(&mut moving, 20, 0, &[0, 1, 3], 3));
    let template = moving.cluster.moves[&20].clone();
    let namespace = IggyNamespace::new(0, 0, 0);
    let (activated_inner, activated_op) = activated();
    let (migrating_inner, migrating_op) = migrating();
    for (format, inner, op) in [
        (SNAPSHOT_FORMAT_VERSION, movable(), 20),
        (26, activated_inner, activated_op),
        (27, migrating_inner, migrating_op),
    ] {
        let record = MoveRecord {
            operation_id: op,
            updated_op: op,
            ..template.clone()
        };
        let mut snapshot = MetadataSnapshot::new(op);
        Streams::from(inner)
            .fill_snapshot(&mut snapshot)
            .expect("filled");
        snapshot.version = format;
        if format == 27 {
            snapshot.change_log.log_id = Some(LOCAL_CLUSTER);
        }
        let streams = snapshot.streams.as_mut().expect("streams");
        streams.cluster.revision = op;
        let _absent = streams.cluster.moves.insert(op, record.clone());
        streams.items[0].1.topics[0].1.partitions[0].transition = Some(op);

        let historical = rmp_serde::to_vec(&MoveVersion27::from(&record)).expect("encodes");
        let current = rmp_serde::to_vec(&record).expect("encodes");
        assert_eq!(
            rmp::decode::read_array_len(&mut historical.as_slice()).expect("array"),
            MOVE_FIELDS_OF_FORMAT_27
        );
        assert_eq!(
            rmp::decode::read_array_len(&mut current.as_slice()).expect("array"),
            MOVE_FIELDS_OF_FORMAT_28
        );
        let encoded = snapshot.encode().expect("encodes");
        let at = encoded
            .windows(current.len())
            .position(|window| window == current.as_slice())
            .expect("the snapshot holds the move");
        let written = [
            &encoded[..at],
            historical.as_slice(),
            &encoded[at + current.len()..],
        ]
        .concat();
        assert_eq!(
            encoded.len() - written.len(),
            current.len() - historical.len()
        );

        let decoded = MetadataSnapshot::decode(&written)
            .unwrap_or_else(|refused| panic!("format {format}: {refused:?}"));
        assert_eq!(decoded.version, format);
        let restored_move = &decoded.streams.as_ref().expect("streams").cluster.moves[&op];
        assert_eq!(restored_move, &record, "format {format}");
        assert_eq!(
            (restored_move.waived_nodes, restored_move.abandonment),
            (0, None),
            "format {format}"
        );
        let restored: Streams = RestoreSnapshot::restore_snapshot(&decoded).expect("restores");
        assert_eq!(
            restored.partition_move(namespace),
            Some(record),
            "format {format}"
        );
    }
}

#[track_caller]
fn reply_ok(reply: &ApplyReply) {
    assert_eq!(reply.code, 0, "refused with {}", reply.code);
}

#[test]
fn given_a_root_that_lists_segments_when_decoding_should_need_its_segment_files() {
    let mut root = MetadataSnapshot::new(9);
    root.streams = Some(streams_section(Vec::new(), vec![LISTED_SEGMENT]));
    let encoded = root.encode().unwrap();

    let refused = MetadataSnapshot::decode(&encoded);
    assert!(
        matches!(
            refused,
            Err(SnapshotError::InvalidState(
                "the root needs its segment files"
            ))
        ),
        "{refused:?}"
    );
    let root = MetadataSnapshot::decode_root(&encoded).unwrap();
    let unfolded = root.validate();
    assert!(
        matches!(
            unfolded,
            Err(SnapshotError::InvalidState(
                "the root needs its segment files"
            ))
        ),
        "a restore validates first, and must not see an empty catalog: {unfolded:?}"
    );
    let streams = root.streams.unwrap();
    assert!(streams.items.is_empty());
    assert_eq!(streams.segments, [LISTED_SEGMENT]);
}

#[test]
fn given_streams_inline_and_in_segments_when_decoding_a_root_should_refuse() {
    let mut root = MetadataSnapshot::new(9);
    root.streams = Some(streams_section(vec![inline_stream()], vec![LISTED_SEGMENT]));
    let encoded = root.encode().unwrap();

    for refused in [
        MetadataSnapshot::decode(&encoded),
        MetadataSnapshot::decode_root(&encoded),
    ] {
        assert!(
            matches!(
                refused,
                Err(SnapshotError::InvalidState(
                    "a root holds streams inline and lists segment files"
                ))
            ),
            "{refused:?}"
        );
    }
}

#[test]
fn given_a_self_contained_snapshot_when_decoding_should_restore_its_bytes() {
    let mut snapshot = MetadataSnapshot::new(9);
    snapshot.streams = Some(streams_section(vec![inline_stream()], Vec::new()));
    let encoded = snapshot.encode().unwrap();

    for decoded in [
        MetadataSnapshot::decode(&encoded),
        MetadataSnapshot::decode_root(&encoded),
    ] {
        assert_eq!(decoded.unwrap().encode().unwrap(), encoded);
    }
}

/// The format whose streams section ends ahead of the cluster records.
pub const FORMAT_TWENTY_ONE: u32 = 21;
/// The format whose streams section ends ahead of the segment list.
pub const FORMAT_TWENTY_TWO: u32 = 22;

/// `snapshot` as a build of format `shape` encoded it, stamped `version`.
/// The streams section holds the elements of that format only: it ends
/// ahead of a field that a later format added, it does not hold that
/// field empty.
pub fn encode_as_earlier_format(snapshot: &MetadataSnapshot, shape: u32, version: u32) -> Vec<u8> {
    #[derive(Serialize)]
    struct EarlierStreams<'a> {
        items: &'a [(usize, StreamSnapshot)],
        revision: u64,
        namespace_revision: u64,
        lifecycle_intents: &'a BTreeMap<u64, LifecycleIntent>,
        retired_origins: &'a BTreeMap<String, RetiredOrigin>,
        /// `None` for format 21, whose section has five elements.
        #[serde(skip_serializing_if = "Option::is_none")]
        cluster: Option<&'a ClusterState>,
    }
    #[derive(Serialize)]
    struct EarlierSnapshot<'a> {
        version: u32,
        created_at: u64,
        sequence_number: u64,
        users: &'a Option<UsersSnapshot>,
        streams: Option<EarlierStreams<'a>>,
        client_table: &'a Option<consensus::ClientTableSnapshot>,
        change_log: &'a ChangeLogSnapshot,
        writer_release: u32,
    }
    let streams = snapshot.streams.as_ref().map(|streams| {
        assert!(
            streams.segments.is_empty(),
            "an earlier format holds every stream inline"
        );
        let cluster = match shape {
            FORMAT_TWENTY_ONE => {
                assert_eq!(
                    streams.cluster,
                    ClusterState::default(),
                    "format 21 holds no cluster record"
                );
                None
            }
            FORMAT_TWENTY_TWO => Some(&streams.cluster),
            other => panic!("format {other} is not an earlier format"),
        };
        EarlierStreams {
            items: &streams.items,
            revision: streams.revision,
            namespace_revision: streams.namespace_revision,
            lifecycle_intents: &streams.lifecycle_intents,
            retired_origins: &streams.retired_origins,
            cluster,
        }
    });
    rmp_serde::to_vec(&EarlierSnapshot {
        version,
        created_at: snapshot.created_at,
        sequence_number: snapshot.sequence_number,
        users: &snapshot.users,
        streams,
        client_table: &snapshot.client_table,
        change_log: &snapshot.change_log,
        writer_release: snapshot.writer_release,
    })
    .unwrap()
}

#[test]
fn given_a_snapshot_of_an_earlier_format_when_decoding_should_read_its_streams_inline() {
    /// An empty msgpack array, which is what this build writes for the
    /// segment list of an inline root and for no predecessor.
    const EMPTY_LIST_BYTES: usize = 1;
    let no_cluster_bytes = rmp_serde::to_vec(&ClusterState::default()).unwrap().len();
    for (shape, cluster, absent_bytes) in [
        (
            FORMAT_TWENTY_ONE,
            ClusterState::default(),
            no_cluster_bytes + 2 * EMPTY_LIST_BYTES,
        ),
        (FORMAT_TWENTY_TWO, admitted_cluster(), 2 * EMPTY_LIST_BYTES),
    ] {
        let mut inline = MetadataSnapshot::new(9);
        inline.streams = Some(StreamsSnapshot {
            cluster,
            ..streams_section(vec![inline_stream()], Vec::new())
        });

        // A root stamped with the format of this build and no list reads as
        // an inline root too. This build never writes one.
        for version in [shape, SNAPSHOT_FORMAT_VERSION] {
            inline.version = version;
            let as_this_build_writes_it = inline.encode().unwrap();
            let encoded = encode_as_earlier_format(&inline, shape, version);
            assert_eq!(
                encoded.len() + absent_bytes,
                as_this_build_writes_it.len(),
                "format {shape}: the image must end its streams section ahead of the later fields"
            );

            for decode in [MetadataSnapshot::decode, MetadataSnapshot::decode_root] {
                let decoded = decode(&encoded).unwrap_or_else(|refused| {
                    panic!("format {shape} stamped {version}: {refused:?}")
                });
                assert_eq!(decoded.version, version);
                let streams = decoded.streams.as_ref().unwrap();
                assert_eq!(streams.items.len(), 1);
                assert_eq!(streams.segments, []);
                assert_eq!(decoded.encode().unwrap(), as_this_build_writes_it);
            }
        }
    }
}

#[test]
fn decode_refuses_any_format_version_outside_the_readable_window() {
    // The stamps that this build reads, as literals: a change of either
    // bound must be a decision, not a side effect.
    const READABLE: std::ops::RangeInclusive<u32> = 21..=31;
    // Version 0 is what a zeroed or absent stamp reads as.
    for stamp in [0, 20, 21, 22, 23, 24, 25, 28, 32] {
        let mut snapshot = MetadataSnapshot::new(9);
        snapshot.version = stamp;
        let encoded = snapshot.encode().unwrap();

        match MetadataSnapshot::decode(&encoded) {
            Ok(decoded) => {
                assert!(READABLE.contains(&stamp), "read a snapshot stamped {stamp}");
                assert_eq!(decoded.version, stamp);
            }
            Err(SnapshotError::UnsupportedFormatVersion { found, expected }) => {
                assert!(
                    !READABLE.contains(&stamp),
                    "refused a snapshot stamped {stamp}"
                );
                assert_eq!(found, stamp);
                assert_eq!(expected, RELEASED_DISKS_SNAPSHOT_FORMAT_VERSION);
            }
            other => panic!("stamped {stamp}: {other:?}"),
        }
    }
}

#[test]
fn decode_refuses_a_shape_change_by_version_not_by_msgpack() {
    // The reason the version is peeked instead of read off the decoded struct: a
    // future build's layout need not decode at all under this one, and the refusal
    // must still name the version rather than whichever field happened to
    // misparse. Emulated by appending an element, which is what a field append
    // looks like on the wire.
    let mut snapshot = MetadataSnapshot::new(4);
    snapshot.version = RELEASED_DISKS_SNAPSHOT_FORMAT_VERSION + 1;
    let current = snapshot.encode().unwrap();
    assert_eq!(current[0] & 0xf0, 0x90, "expected a msgpack fixarray");
    let mut future = vec![0x90 | ((current[0] & 0x0f) + 1)];
    future.extend_from_slice(&current[1..]);
    future.push(0xc0);

    match MetadataSnapshot::decode(&future) {
        Err(SnapshotError::UnsupportedFormatVersion { found, .. }) => {
            assert_eq!(found, RELEASED_DISKS_SNAPSHOT_FORMAT_VERSION + 1);
        }
        other => panic!("expected an unsupported-version refusal, got {other:?}"),
    }
}

#[test]
fn decode_reports_deserialization_when_no_version_is_readable() {
    // Bytes carrying no version field are corruption, not a version skew, and the
    // msgpack error names that far better than a fabricated version would.
    match MetadataSnapshot::decode(&[0xa3, b'n', b'o', b'!']) {
        Err(SnapshotError::Deserialize(_)) => {}
        other => panic!("expected a deserialization error, got {other:?}"),
    }
}

#[test]
fn roundtrip_with_data() {
    let ts = IggyTimestamp::from(1_694_968_446_131_680_u64);

    let mut snapshot = MetadataSnapshot::new(100);
    snapshot.streams = Some(StreamsSnapshot {
        lifecycle_intents: std::collections::BTreeMap::default(),
        retired_origins: std::collections::BTreeMap::default(),
        cluster: ClusterState::default(),
        segments: Vec::new(),
        predecessors: std::collections::BTreeSet::new(),
        restored_revision: None,
        revision: 0,
        namespace_revision: 0,
        items: vec![(
            0,
            StreamSnapshot {
                id: 0,
                name: "events".to_string(),
                created_at: ts,
                stats: StatsSnapshot {
                    size_bytes: 1024,
                    messages_count: 50,
                    segments_count: 2,
                },
                topics: vec![(
                    0,
                    TopicSnapshot {
                        id: 0,
                        name: "topic".to_string(),
                        created_at: ts,
                        stats: StatsSnapshot {
                            size_bytes: 256,
                            messages_count: 12,
                            segments_count: 1,
                        },
                        partitions: vec![PartitionSnapshot {
                            id: 0,
                            consensus_group_id: 33,
                            created_at: ts,
                            created_revision: 0,
                            deleted_up_to_offset: 0,
                            created_view: 0,
                            members: vec![2, 0, 1],
                            retirement_debt_op: 9,
                            created_op: 11,
                            configuration_epoch: 0,
                            incarnations: Vec::new(),
                            epoch_view: 0,
                            transition: None,
                            first_offset_deleted: false,
                        }],
                        consumer_groups: Vec::new(),
                        // Nonzero and distinct from every id above so the
                        // roundtrip assert below proves the field survives
                        // instead of matching a default.
                        next_consumer_group_id: 5,
                        options: ResourceOptions::default(),
                        consumer_group_catalog_op: 7,
                        created_op: 8,
                        shadow: None,
                        // A restored geo topic's marker survives the
                        // roundtrip, as every replica that builds its
                        // partitions later reads it.
                        recovered_from: Some(0x0a0a_0a0a_0a0a_0a0a_0a0a_0a0a_0a0a_0a0a),
                    },
                )],
                options: ResourceOptions::default(),
                created_op: 9,
                shadow: None,
            },
        )],
    });

    let encoded = snapshot.encode().unwrap();
    let decoded = MetadataSnapshot::decode(&encoded).unwrap();

    assert_eq!(decoded.sequence_number, 100);
    assert!(decoded.users.is_none());

    let streams = decoded.streams.as_ref().unwrap();
    assert_eq!(streams.items.len(), 1);

    let (slab_id, stream) = &streams.items[0];
    assert_eq!(*slab_id, 0);
    assert_eq!(stream.name, "events");
    assert_eq!(stream.created_at.as_micros(), ts.as_micros());
    assert_eq!(stream.stats.size_bytes, 1024);
    assert_eq!(stream.stats.messages_count, 50);
    assert_eq!(stream.stats.segments_count, 2);
    assert_eq!(stream.topics.len(), 1);
    let (_, topic) = &stream.topics[0];
    assert_eq!(topic.partitions.len(), 1);
    assert_eq!(topic.partitions[0].consensus_group_id, 33);
    assert_eq!(topic.partitions[0].retirement_debt_op, 9);
    assert_eq!(topic.partitions[0].created_op, 11);
    // Never-reuse counter: `#[serde(default)]` would silently restore 0 if
    // the field were dropped from the wire format, so pin its survival.
    assert_eq!(topic.next_consumer_group_id, 5);
    assert_eq!(topic.consumer_group_catalog_op, 7);
    assert_eq!(topic.created_op, 8);
    assert_eq!(
        topic.recovered_from,
        Some(0x0a0a_0a0a_0a0a_0a0a_0a0a_0a0a_0a0a_0a0a)
    );
}

fn user_snapshot_fixture(id: u32, username: &str, password_hash: &str) -> UserSnapshot {
    use iggy_common::UserStatus;
    UserSnapshot {
        id,
        username: username.to_string(),
        password_hash: password_hash.to_string(),
        status: UserStatus::Active,
        created_at: IggyTimestamp::from(1_694_968_446_131_680_u64),
        access_revision: 1,
        permissions: None,
        options: ResourceOptions::default(),
    }
}

fn stream_snapshot_fixture(id: usize, name: &str, stats: StatsSnapshot) -> StreamSnapshot {
    StreamSnapshot {
        id,
        name: name.to_string(),
        created_at: IggyTimestamp::from(1_694_968_446_131_680_u64),
        stats,
        topics: vec![],
        options: ResourceOptions::default(),
        created_op: 0,
        shadow: None,
    }
}

#[test]
fn roundtrip_with_slab_gaps() {
    use crate::stm::stream::StreamsSnapshot;
    use crate::stm::user::{PermissionerSnapshot, UsersSnapshot};

    let users_snap = UsersSnapshot {
        grants_by_creation: ahash::AHashMap::new(),
        items: vec![
            (0, user_snapshot_fixture(0, "alice", "hash_a")),
            (2, user_snapshot_fixture(2, "charlie", "hash_c")),
        ],
        personal_access_tokens: vec![],
        permissioner: PermissionerSnapshot {
            users_permissions: vec![],
            users_streams_permissions: vec![],
            users_that_can_poll_messages_from_all_streams: vec![],
            users_that_can_send_messages_to_all_streams: vec![],
            users_that_can_poll_messages_from_specific_streams: vec![],
            users_that_can_send_messages_to_specific_streams: vec![],
        },
    };

    let streams_snap = StreamsSnapshot {
        lifecycle_intents: std::collections::BTreeMap::default(),
        retired_origins: std::collections::BTreeMap::default(),
        cluster: ClusterState::default(),
        segments: Vec::new(),
        predecessors: std::collections::BTreeSet::new(),
        restored_revision: None,
        revision: 0,
        namespace_revision: 0,
        items: vec![
            (
                0,
                stream_snapshot_fixture(
                    0,
                    "stream-0",
                    StatsSnapshot {
                        size_bytes: 100,
                        messages_count: 10,
                        segments_count: 1,
                    },
                ),
            ),
            (
                3,
                stream_snapshot_fixture(
                    3,
                    "stream-3",
                    StatsSnapshot {
                        size_bytes: 200,
                        messages_count: 20,
                        segments_count: 2,
                    },
                ),
            ),
        ],
    };

    let mut snapshot = MetadataSnapshot::new(99);
    snapshot.users = Some(users_snap);
    snapshot.streams = Some(streams_snap);

    let encoded = snapshot.encode().unwrap();
    let decoded = MetadataSnapshot::decode(&encoded).unwrap();

    let restored_users: crate::stm::user::Users =
        RestoreSnapshot::restore_snapshot(&decoded).unwrap();

    let mut verify = MetadataSnapshot::new(0);
    restored_users.fill_snapshot(&mut verify).unwrap();
    let users_snap = verify.users.unwrap();
    assert_eq!(users_snap.items.len(), 2);
    assert_eq!(users_snap.items[0].0, 0);
    assert_eq!(users_snap.items[0].1.username, "alice");
    assert_eq!(users_snap.items[0].1.id, 0);
    assert_eq!(users_snap.items[1].0, 2);
    assert_eq!(users_snap.items[1].1.username, "charlie");
    assert_eq!(users_snap.items[1].1.id, 2);

    let restored_streams: crate::stm::stream::Streams =
        RestoreSnapshot::restore_snapshot(&decoded).unwrap();

    let mut verify = MetadataSnapshot::new(0);
    restored_streams.fill_snapshot(&mut verify).unwrap();
    let streams_snap = verify.streams.unwrap();
    assert_eq!(streams_snap.items.len(), 2);
    assert_eq!(streams_snap.items[0].0, 0);
    assert_eq!(streams_snap.items[0].1.name, "stream-0");
    assert_eq!(streams_snap.items[1].0, 3);
    assert_eq!(streams_snap.items[1].1.name, "stream-3");
}

fn stored_duties() -> StoreDuties {
    StoreDuties {
        claim: Some(StoreClaim {
            node: 0,
            incarnation: StorageIncarnation::from(0x10),
            successor: Some(1),
            revision: 9,
        }),
        releases: std::collections::BTreeMap::from([(
            1,
            StoreRelease {
                incarnation: StorageIncarnation::from(0x11),
                successor: Some(2),
            },
        )]),
    }
}

/// Request 5 admitted at op 38 and cancelled by request 6 at op 39, request
/// 7 admitted at op 40 and bound to a disk at op 41, and request 8 admitted
/// at op 42 and still pending.
fn admitted_cluster() -> ClusterState {
    let mut cluster = ClusterState::default();
    let partitions = StreamsInner::new();
    let at = IggyTimestamp::from(1_000);
    let context = |metadata_op| ApplyContext {
        metadata_op,
        ..ApplyContext::default()
    };
    let mut pending = admission_request(8, 41, None, EXPIRES_US);
    if let WireClusterAction::AdmitNode(admission) = &mut pending.request.action {
        admission.endpoint = endpoint("10.0.0.10");
    }
    let bind = BindClusterNodeRequest {
        operation_id: 40,
        storage_incarnation: u128::MAX - 2,
        certificate: Some([11; 32]),
    };
    let applied = [
        cluster.manage(
            &admission_request(5, 0, None, EXPIRES_US),
            &partitions,
            &context(38),
            at,
        ),
        cluster.manage(&cancel(6, 38, 38), &partitions, &context(39), at),
        cluster.manage(
            &admission_request(7, 39, None, EXPIRES_US),
            &partitions,
            &context(40),
            at,
        ),
        cluster.bind(&bind, &context(41), at),
        cluster.manage(&pending, &partitions, &context(42), at),
    ];
    for reply in applied {
        assert_eq!(reply.code, 0);
    }
    cluster
}

/// [`learner_fixture`] with release level 2 fully activated, and the next free op.
fn activated() -> (StreamsInner, u64) {
    let mut inner = learner_fixture();
    let topic = &mut inner.items.make_mut(0, WITHOUT_OP).expect("stream").topics[0];
    topic.resolved.runtime.durability = Durability::Persisted;
    topic.resolved.runtime.consumer_offset_durability = Durability::Persisted;
    let activate = resolved_request(
        91,
        inner.cluster.revision,
        WireClusterAction::ActivateRelease {
            source_level: SOURCE_RELEASE_LEVEL,
            target_level: TARGET_RELEASE_LEVEL,
        },
    );
    let root = ApplyContext {
        user_id: DEFAULT_ROOT_USER_ID,
        ..client(20)
    };
    let generation = reply(&apply_at(&mut inner, &activate, root)).operation_id;
    let operation = inner
        .cluster
        .activation
        .active()
        .expect("activation")
        .clone();
    let authorize = ReportClusterTransitionRequest::AuthorizeActivation {
        generation,
        inventory_digest: operation.inventory_digest(),
    };
    reply_ok(&report(&mut inner, authorize, 21));
    let metadata_barrier = ActivationBarrier {
        op: 22,
        checksum: 19,
    };
    let order = ReportClusterTransitionRequest::OrderMetadataActivationBarrier { generation };
    let context = ApplyContext {
        metadata_op: metadata_barrier.op,
        prepare_checksum: metadata_barrier.checksum,
        ..ApplyContext::default()
    };
    reply_ok(&apply_at(&mut inner, &order, context));
    let mut op = metadata_barrier.op;
    for (key, group) in operation.groups {
        let barrier = if key.namespace == METADATA_GROUP {
            metadata_barrier
        } else {
            ActivationBarrier { op: 5, checksum: 7 }
        };
        for member in group.participants {
            op += 1;
            let crossed = ReportClusterTransitionRequest::ActivationCrossed {
                generation,
                namespace: key.namespace,
                incarnation: key.incarnation,
                configuration_epoch: key.configuration_epoch,
                node: member.slot,
                disk: u128::from(member.disk),
                barrier_op: barrier.op,
                barrier_checksum: barrier.checksum,
            };
            reply_ok(&report(&mut inner, crossed, op));
        }
    }
    op += 1;
    let finish = ReportClusterTransitionRequest::FinishActivation { generation };
    reply_ok(&report(&mut inner, finish, op));
    assert!(inner.cluster.activation.active().is_none());
    (inner, op + 1)
}

/// [`activated`] with a migration begun at the op before the returned one.
fn migrating() -> (StreamsInner, u64) {
    let (mut inner, op) = activated();
    inner.cluster.migration.local_cluster = Some(LOCAL_CLUSTER);
    let begin = resolved_request(
        1,
        inner.cluster.revision,
        WireClusterAction::BeginMigration {
            verifier: Some(
                MigrationOpening::verification_key(&SIGNING_SEED)
                    .expect("verification key")
                    .into(),
            ),
            migration_id: MIGRATION_ID,
            generation: 1,
            target_cluster: TARGET_CLUSTER,
        },
    );
    let root = ApplyContext {
        user_id: DEFAULT_ROOT_USER_ID,
        ..client(op)
    };
    assert_eq!(reply(&apply_at(&mut inner, &begin, root)).operation_id, op);
    (inner, op + 1)
}
