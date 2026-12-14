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

use iggy::prelude::*;
use iggy_common::{OptionsScope, descriptors_for, topic_option_keys};
use integration::harness::{backup_commit_budget, wait_for_topic};
use integration::iggy_harness;
use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr;

#[iggy_harness(test_client_transport = [Tcp, Http])]
async fn given_manage_users_caller_when_updating_root_should_return_4108_and_keep_root_active(
    harness: &TestHarness,
) {
    let root = harness.root_client().await.expect("root client");
    let root_id = Identifier::numeric(0).expect("root id");
    root.create_user(
        "manager",
        "secret123",
        UserStatus::Active,
        Some(Permissions {
            global: GlobalPermissions {
                manage_users: true,
                ..GlobalPermissions::default()
            },
            streams: None,
        }),
        &UserCreateOptions::default(),
    )
    .await
    .expect("create manager");
    let manager = harness.new_client().await.expect("manager client");
    manager
        .login_user("manager", "secret123")
        .await
        .expect("manager login");

    for patch in [
        UserUpdateOptions {
            username: Some("root-renamed".to_owned()),
            ..UserUpdateOptions::default()
        },
        UserUpdateOptions {
            status: Some(UserStatus::Inactive),
            ..UserUpdateOptions::default()
        },
    ] {
        let error = manager
            .update_user(&root_id, &patch)
            .await
            .expect_err("manager cannot rename or deactivate root");
        assert_policy_error(error, &IggyError::CannotModifyRootUser);
    }

    let unchanged = root
        .get_user(&root_id)
        .await
        .expect("read root")
        .expect("root exists");
    assert_eq!(unchanged.username, "iggy");
    assert_eq!(unchanged.status, UserStatus::Active);
}

#[iggy_harness]
async fn given_topic_scope_when_describing_options_should_list_the_catalog(harness: &TestHarness) {
    let client = harness.root_client().await.unwrap();
    let specs = client.describe_options(OptionsScope::Topic).await.unwrap();
    let served: BTreeSet<&str> = specs.iter().map(|spec| spec.key.as_str()).collect();
    let catalog: BTreeSet<String> = descriptors_for(OptionsScope::Topic)
        .filter(|descriptor| descriptor.is_described())
        .map(|descriptor| descriptor.key.to_string())
        .collect();
    // Exact equality, not per-key contains: the catalog is the only way a
    // client discovers a key, so a key accepted but unlisted is undiscoverable
    // and one listed but unaccepted is a lie.
    assert_eq!(
        served,
        catalog.iter().map(String::as_str).collect::<BTreeSet<_>>()
    );
    // `partitions_count` is a fixed field of the CreateTopic command, not a
    // topic setting, and internal bookkeeping keys are never described.
    assert!(!served.contains("partitions_count"));
    assert!(!served.contains("critical_keys"));
    let flags = |key: &str| {
        let spec = specs.iter().find(|spec| spec.key == key).unwrap();
        (spec.updatable, spec.resettable, spec.secret, spec.read_only)
    };
    assert_eq!(flags("name"), (true, false, false, false));
    assert_eq!(flags("message_expiry"), (true, true, false, false));
    assert_eq!(flags("max_topic_size"), (true, true, false, false));
    assert_eq!(flags("compression_algorithm"), (false, false, false, false));
    assert_eq!(flags("segment_size"), (false, false, false, false));
    // The default replication factor is the server's `"all"`: every node.
    let nodes = u32::try_from(harness.cluster_size()).unwrap();
    let replication_factor = specs
        .iter()
        .find(|spec| spec.key == "replication_factor")
        .unwrap();
    assert_eq!(replication_factor.default_value, nodes.to_le_bytes());
}

#[iggy_harness]
async fn given_runtime_knobs_when_creating_topic_should_persist_them_per_topic(
    harness: &TestHarness,
) {
    let client = harness.root_client().await.unwrap();
    client
        .create_stream("knob-stream", &StreamCreateOptions::default())
        .await
        .unwrap();
    let stream = Identifier::named("knob-stream").unwrap();

    // Zero is rejected: a flush threshold of zero never trips.
    let zero_threshold = client
        .create_topic(
            &stream,
            "knob-zero",
            &TopicCreateOptions {
                partitions_count: Some(1),
                messages_required_to_save: Some(0),
                ..TopicCreateOptions::default()
            },
        )
        .await;
    assert!(zero_threshold.is_err(), "zero flush threshold must reject");

    client
        .create_topic(
            &stream,
            "knob-topic",
            &TopicCreateOptions {
                partitions_count: Some(1),
                durability: iggy_common::Durability::Persisted,
                messages_required_to_save: Some(7),
                size_of_messages_required_to_save: Some(IggyByteSize::from(4096u64)),
                segment_size: Some(IggyByteSize::from(1024 * 1024u64)),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .unwrap();

    let details = client
        .get_topic(&stream, &Identifier::named("knob-topic").unwrap())
        .await
        .unwrap()
        .expect("topic exists");
    // The SDK sends both durability fields, including the independently
    // defaulted offset policy. Explicit provenance describes those wire keys.
    for (key, expected_explicit) in [
        (topic_option_keys::DURABILITY, true),
        (topic_option_keys::CONSUMER_OFFSET_DURABILITY, true),
        (topic_option_keys::MESSAGES_REQUIRED_TO_SAVE, true),
        (topic_option_keys::SIZE_OF_MESSAGES_REQUIRED_TO_SAVE, true),
        // Never sent, so admission derived it from the built-in default.
        (topic_option_keys::PREALLOCATE_SEGMENTS, false),
    ] {
        let option = details
            .options
            .get(&HeaderKey::from_str(key).unwrap())
            .unwrap_or_else(|| panic!("{key} echoes back"));
        assert_eq!(option.explicit, expected_explicit, "{key} provenance");
    }

    // Messages still flow with the per-topic thresholds installed.
    let mut messages = vec![
        IggyMessage::builder()
            .payload("knob".into())
            .build()
            .unwrap(),
    ];
    let topic = Identifier::named("knob-topic").unwrap();
    client
        .send_messages(
            &stream,
            &topic,
            &Partitioning::partition_id(0),
            &mut messages,
        )
        .await
        .unwrap();
    let polled = client
        .poll_messages(
            &stream,
            &topic,
            0,
            &Consumer::new(Identifier::numeric(1).unwrap()),
            &PollingStrategy::offset(0),
            PollOptions {
                count: 10,
                ..PollOptions::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(polled.messages.len(), 1);
}

/// The harness server has no object store, so it refuses every geo topic. A
/// setting a geo topic cannot have is refused before the store matters.
#[iggy_harness(test_client_transport = [Tcp, Http])]
async fn given_a_topic_type_when_creating_topic_should_refuse_geo_and_report_normal(
    harness: &TestHarness,
) {
    let client = harness.root_client().await.unwrap();
    client
        .create_stream("typed-stream", &StreamCreateOptions::default())
        .await
        .unwrap();
    let stream = Identifier::named("typed-stream").unwrap();
    let typed = |topic_type: Option<TopicType>, geo_mode: Option<GeoMode>| TopicCreateOptions {
        partitions_count: Some(1),
        topic_type,
        geo_mode,
        ..TopicCreateOptions::default()
    };

    let refused = [
        (
            "geo",
            typed(Some(TopicType::Geo), None),
            IggyError::FeatureUnavailable,
        ),
        (
            "geo-tiered",
            typed(Some(TopicType::Geo), Some(GeoMode::GeoTiered)),
            IggyError::FeatureUnavailable,
        ),
        (
            "normal-with-mode",
            typed(None, Some(GeoMode::Geo)),
            IggyError::InvalidOptionValue(topic_option_keys::GEO_MODE.to_owned()),
        ),
        (
            "geo-tiered-storage",
            TopicCreateOptions {
                tiered_storage: Some(true),
                ..typed(Some(TopicType::Geo), None)
            },
            IggyError::InvalidOptionValue(topic_option_keys::TIERED_STORAGE.to_owned()),
        ),
        (
            "geo-mutable",
            TopicCreateOptions {
                partition_resize_policy: Some(PartitionResizePolicy::Mutable),
                ..typed(Some(TopicType::Geo), None)
            },
            IggyError::InvalidOptionValue(topic_option_keys::PARTITION_RESIZE_POLICY.to_owned()),
        ),
    ];
    for (name, options, expected) in &refused {
        let error = client
            .create_topic(&stream, name, options)
            .await
            .expect_err("the server refuses this topic type");
        assert_policy_error(error, &expected.clone());
    }

    client
        .create_topic(&stream, "normal", &typed(None, None))
        .await
        .unwrap();
    let details = client
        .get_topic(&stream, &Identifier::named("normal").unwrap())
        .await
        .unwrap()
        .expect("topic exists");
    let topic_type = details
        .options
        .get(&HeaderKey::from(OptionKey::TopicType))
        .expect("topic_type echoes back");
    assert!(!topic_type.explicit, "admission derived the type");
    assert_eq!(topic_type.value.as_bytes(), b"normal");
    assert!(
        !details
            .options
            .contains_key(&HeaderKey::from(OptionKey::GeoMode))
    );
    let resolved = details.resolved_options();
    assert_eq!(resolved.topic_type, TopicType::Normal);
    assert_eq!(resolved.geo_mode, None);

    for (name, _, _) in &refused {
        assert!(
            client
                .get_topic(&stream, &Identifier::named(name).unwrap())
                .await
                .unwrap()
                .is_none(),
            "a refused create leaves no {name} topic"
        );
    }
}

#[iggy_harness]
async fn given_stream_and_user_scopes_when_describing_options_should_report_mutability(
    harness: &TestHarness,
) {
    let client = harness.root_client().await.unwrap();
    for scope in [OptionsScope::Stream, OptionsScope::User] {
        let specs = client.describe_options(scope).await.unwrap();
        let served: BTreeSet<String> = specs.iter().map(|spec| spec.key.clone()).collect();
        let catalog: BTreeSet<String> = descriptors_for(scope)
            .filter(|descriptor| descriptor.is_described())
            .map(|descriptor| descriptor.key.to_string())
            .collect();
        assert_eq!(served, catalog, "{scope}");
    }
    let stream_specs = client.describe_options(OptionsScope::Stream).await.unwrap();
    let flags = |key: &str| {
        let spec = stream_specs.iter().find(|spec| spec.key == key).unwrap();
        (spec.updatable, spec.resettable, spec.secret, spec.read_only)
    };
    assert_eq!(flags("name"), (true, false, false, false));
    assert_eq!(flags("encryption_key"), (false, false, true, false));
    assert_eq!(flags("encryption_key_source"), (false, false, false, true));
    assert_eq!(
        flags("encryption_key_fingerprint"),
        (false, false, false, true)
    );
}

#[iggy_harness]
async fn given_explicit_segment_size_when_creating_topic_should_roll_at_it(harness: &TestHarness) {
    let client = harness.root_client().await.unwrap();
    client
        .create_stream("seg-stream", &StreamCreateOptions::default())
        .await
        .unwrap();
    let stream = Identifier::named("seg-stream").unwrap();

    // Below the floor: denied with the key name before consensus.
    let too_small = client
        .create_topic(
            &stream,
            "seg-too-small",
            &TopicCreateOptions {
                partitions_count: Some(1),
                segment_size: Some(IggyByteSize::from(1024u64)),
                ..TopicCreateOptions::default()
            },
        )
        .await;
    assert!(too_small.is_err(), "1 KiB segment must be rejected");

    client
        .create_topic(
            &stream,
            "seg-topic",
            &TopicCreateOptions {
                partitions_count: Some(1),
                segment_size: Some(IggyByteSize::from(1024 * 1024u64)),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .unwrap();

    let topic = Identifier::named("seg-topic").unwrap();
    let details = client
        .get_topic(&stream, &topic)
        .await
        .unwrap()
        .expect("topic exists");
    let segment_key = HeaderKey::from_str(topic_option_keys::SEGMENT_SIZE).unwrap();
    let segment = details
        .options
        .get(&segment_key)
        .expect("explicit segment size echoes back");
    assert!(segment.explicit);
    assert_eq!(
        u64::from_le_bytes(segment.value.as_bytes().try_into().unwrap()),
        1024 * 1024
    );

    // Push ~3 MiB through a 1 MiB segment: the partition must roll.
    let payload = vec![b'x'; 512 * 1024];
    for _ in 0..6 {
        let mut messages = vec![
            IggyMessage::builder()
                .payload(payload.clone().into())
                .build()
                .unwrap(),
        ];
        client
            .send_messages(
                &stream,
                &topic,
                &Partitioning::partition_id(0),
                &mut messages,
            )
            .await
            .unwrap();
    }
    // A node rolls a segment when it persists committed messages, so the
    // count can trail the send replies on any node.
    let details = wait_for_topic(
        &client,
        &stream,
        &topic,
        backup_commit_budget(harness),
        |details| details.partitions[0].segments_count > 1,
    )
    .await;
    assert!(
        details.partitions[0].segments_count > 1,
        "3 MiB through a 1 MiB segment must roll at least once, got {} segments",
        details.partitions[0].segments_count
    );
}

#[iggy_harness]
async fn given_explicit_expiry_when_creating_topic_should_echo_provenance(harness: &TestHarness) {
    let client = harness.root_client().await.unwrap();
    client
        .create_stream("options-stream", &StreamCreateOptions::default())
        .await
        .unwrap();
    client
        .create_topic(
            &Identifier::named("options-stream").unwrap(),
            "options-topic",
            &TopicCreateOptions {
                partitions_count: Some(2),
                message_expiry: Some(IggyExpiry::ExpireDuration("5m".parse().unwrap())),
                segment_size: Some(IggyByteSize::from(1024 * 1024u64)),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .unwrap();

    let details = client
        .get_topic(
            &Identifier::named("options-stream").unwrap(),
            &Identifier::named("options-topic").unwrap(),
        )
        .await
        .unwrap()
        .expect("topic exists");
    assert_eq!(details.partitions_count, 2);

    let expiry_key = HeaderKey::from_str(topic_option_keys::MESSAGE_EXPIRY).unwrap();
    let expiry = details
        .options
        .get(&expiry_key)
        .expect("explicit expiry echoes back");
    assert!(expiry.explicit, "client-sent key keeps its provenance");

    let size_key = HeaderKey::from_str(topic_option_keys::MAX_TOPIC_SIZE).unwrap();
    let size = details
        .options
        .get(&size_key)
        .expect("derived size echoes back");
    assert!(!size.explicit, "default-filled key is marked derived");

    // partitions_count never reaches the options map: it is a command field.
    let partitions_key = HeaderKey::from_str("partitions_count").unwrap();
    assert!(!details.options.contains_key(&partitions_key));
}

#[iggy_harness]
async fn given_update_options_when_updating_topic_should_patch_not_replace(harness: &TestHarness) {
    let client = harness.root_client().await.unwrap();
    client
        .create_stream("update-stream", &StreamCreateOptions::default())
        .await
        .unwrap();
    let stream = Identifier::named("update-stream").unwrap();
    let topic = Identifier::named("update-topic").unwrap();

    client
        .create_topic(
            &stream,
            "update-topic",
            &TopicCreateOptions {
                partitions_count: Some(1),
                segment_size: Some(IggyByteSize::from(1024 * 1024u64)),
                durability: iggy_common::Durability::Persisted,
                ..TopicCreateOptions::default()
            },
        )
        .await
        .unwrap();

    // A create-time knob is refused by name: nothing re-pushes it to the
    // partitions, so storing it would read as applied and not be.
    let create_only = client
        .update_topic(
            &stream,
            &topic,
            &TopicUpdateOptions {
                name: Some("update-topic".to_owned()),
                raw: BTreeMap::from([(
                    topic_option_keys::SEGMENT_SIZE.to_string(),
                    "2MiB".to_string(),
                )]),
                ..TopicUpdateOptions::default()
            },
        )
        .await;
    assert!(create_only.is_err(), "segment_size must be create-only");

    client
        .update_topic(
            &stream,
            &topic,
            &TopicUpdateOptions {
                name: Some("update-topic".to_owned()),
                ..TopicUpdateOptions::default()
            },
        )
        .await
        .unwrap();

    let details = client
        .get_topic(&stream, &topic)
        .await
        .unwrap()
        .expect("topic exists");
    // The update preserves creation provenance. Both durability defaults were
    // sent by the SDK at creation, whereas preallocate_segments was omitted.
    for (key, expected_explicit) in [
        (topic_option_keys::SEGMENT_SIZE, true),
        (topic_option_keys::DURABILITY, true),
        (topic_option_keys::CONSUMER_OFFSET_DURABILITY, true),
        (topic_option_keys::PREALLOCATE_SEGMENTS, false),
    ] {
        let option = details
            .options
            .get(&HeaderKey::from_str(key).unwrap())
            .unwrap_or_else(|| panic!("{key} survives the update"));
        assert_eq!(option.explicit, expected_explicit, "{key} provenance");
    }
    let segment_key = HeaderKey::from_str(topic_option_keys::SEGMENT_SIZE).unwrap();
    let segment = details.options.get(&segment_key).unwrap();
    assert_eq!(
        u64::from_le_bytes(segment.value.as_bytes().try_into().unwrap()),
        1024 * 1024,
        "an update must not reset a key it never sent"
    );
}

#[iggy_harness]
async fn given_unknown_key_when_updating_stream_or_user_should_reject(harness: &TestHarness) {
    let client = harness.root_client().await.unwrap();
    client
        .create_stream("opt-stream", &StreamCreateOptions::default())
        .await
        .unwrap();

    // A key outside the catalog is refused by name rather than stored where
    // nothing reads it.
    let stream_rejected = client
        .update_stream(
            &Identifier::named("opt-stream").unwrap(),
            &StreamUpdateOptions {
                name: Some("opt-stream".to_owned()),
                raw: BTreeMap::from([("future_key".to_string(), "1".to_string())]),
                ..StreamUpdateOptions::default()
            },
        )
        .await;
    assert!(stream_rejected.is_err(), "unknown stream key must reject");

    // An empty block still succeeds: that is the plain rename path.
    client
        .update_stream(
            &Identifier::named("opt-stream").unwrap(),
            &StreamUpdateOptions {
                name: Some("opt-stream-renamed".to_owned()),
                ..StreamUpdateOptions::default()
            },
        )
        .await
        .unwrap();

    client
        .create_user(
            "opt-user",
            "secret123",
            UserStatus::Active,
            None,
            &UserCreateOptions::default(),
        )
        .await
        .unwrap();
    let user = Identifier::named("opt-user").unwrap();
    let user_rejected = client
        .update_user(
            &user,
            &UserUpdateOptions {
                username: Some("opt-user".to_owned()),
                raw: BTreeMap::from([("future_key".to_string(), "1".to_string())]),
                ..UserUpdateOptions::default()
            },
        )
        .await;
    assert!(user_rejected.is_err(), "unknown user key must reject");

    client
        .update_user(
            &user,
            &UserUpdateOptions {
                username: Some("opt-user-renamed".to_owned()),
                ..UserUpdateOptions::default()
            },
        )
        .await
        .unwrap();
}

#[iggy_harness]
async fn given_sentinel_zeros_when_creating_topic_should_report_resolved_defaults(
    harness: &TestHarness,
) {
    let client = harness.root_client().await.unwrap();
    client
        .create_stream("sentinel-stream", &StreamCreateOptions::default())
        .await
        .unwrap();
    let stream = Identifier::named("sentinel-stream").unwrap();

    // 0 means "resolve the server default", not "expire immediately" / "no
    // space". Admission normalizes it away, so the stored map must report the
    // resolved value as derived -- never a literal 0 marked explicit, which is
    // what a client would then read back as the effective configuration.
    client
        .create_topic(
            &stream,
            "sentinel-topic",
            &TopicCreateOptions {
                partitions_count: Some(1),
                message_expiry: Some(IggyExpiry::from(0u64)),
                max_topic_size: Some(MaxTopicSize::from(0u64)),
                segment_size: Some(IggyByteSize::from(0u64)),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .unwrap();

    let details = client
        .get_topic(&stream, &Identifier::named("sentinel-topic").unwrap())
        .await
        .unwrap()
        .expect("topic exists");

    for key in [
        topic_option_keys::MESSAGE_EXPIRY,
        topic_option_keys::MAX_TOPIC_SIZE,
        topic_option_keys::SEGMENT_SIZE,
    ] {
        let option = details
            .options
            .get(&HeaderKey::from_str(key).unwrap())
            .unwrap_or_else(|| panic!("{key} resolves to a default rather than vanishing"));
        assert!(
            !option.explicit,
            "{key} sentinel must resolve to a derived default, not persist as explicit"
        );
        assert_ne!(
            option.value.as_bytes(),
            0u64.to_le_bytes(),
            "{key} must report the resolved value, not the sentinel"
        );
    }
}

#[iggy_harness]
async fn given_rename_only_when_updating_topic_should_leave_settings_alone(harness: &TestHarness) {
    let client = harness.root_client().await.unwrap();
    client
        .create_stream("patch-stream", &StreamCreateOptions::default())
        .await
        .unwrap();
    let stream = Identifier::named("patch-stream").unwrap();

    client
        .create_topic(
            &stream,
            "patch-topic",
            &TopicCreateOptions {
                partitions_count: Some(1),
                compression_algorithm: Some(CompressionAlgorithm::Gzip),
                message_expiry: Some(IggyExpiry::from(5_000_000u64)),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .unwrap();
    let topic = Identifier::named("patch-topic").unwrap();

    // Settings live only in the options block, so an update that carries none
    // of them is a pure rename. While they were fixed fields of the command
    // this was impossible: every update rewrote all three whether or not the
    // caller meant to.
    client
        .update_topic(
            &stream,
            &topic,
            &TopicUpdateOptions {
                name: Some("patch-renamed".to_owned()),
                ..TopicUpdateOptions::default()
            },
        )
        .await
        .unwrap();

    let details = client
        .get_topic(&stream, &Identifier::named("patch-renamed").unwrap())
        .await
        .unwrap()
        .expect("topic exists");
    assert_eq!(details.name, "patch-renamed");
    assert_eq!(
        details.resolved_options().compression_algorithm,
        CompressionAlgorithm::Gzip
    );
    assert_eq!(
        details.resolved_options().message_expiry,
        IggyExpiry::from(5_000_000u64)
    );

    // Sending one key changes that key and leaves the other alone.
    client
        .update_topic(
            &stream,
            &Identifier::named("patch-renamed").unwrap(),
            &TopicUpdateOptions {
                name: Some("patch-renamed".to_owned()),
                message_expiry: Some(IggyExpiry::from(9_000_000u64)),
                ..TopicUpdateOptions::default()
            },
        )
        .await
        .unwrap();

    let details = client
        .get_topic(&stream, &Identifier::named("patch-renamed").unwrap())
        .await
        .unwrap()
        .expect("topic exists");
    assert_eq!(
        details.resolved_options().message_expiry,
        IggyExpiry::from(9_000_000u64)
    );
    assert_eq!(
        details.resolved_options().compression_algorithm,
        CompressionAlgorithm::Gzip,
        "a key the update did not carry keeps its value"
    );
}

#[iggy_harness(test_client_transport = [Tcp, Http, Quic, WebSocket])]
async fn given_resize_policy_when_resizing_should_enforce_the_immutable_partition_set(
    harness: &TestHarness,
) {
    let client = harness.root_client().await.unwrap();
    client
        .create_stream("resize-stream", &StreamCreateOptions::default())
        .await
        .unwrap();
    let stream = Identifier::named("resize-stream").unwrap();
    let policy_key = HeaderKey::from_str(topic_option_keys::PARTITION_RESIZE_POLICY).unwrap();

    for (name, policy) in [
        ("default", None),
        ("mutable", Some(PartitionResizePolicy::Mutable)),
        ("fixed", Some(PartitionResizePolicy::Fixed)),
    ] {
        let created = client
            .create_topic(
                &stream,
                name,
                &TopicCreateOptions {
                    partitions_count: Some(2),
                    partition_resize_policy: policy,
                    ..TopicCreateOptions::default()
                },
            )
            .await
            .unwrap();
        let effective = policy.unwrap_or_default();
        assert_eq!(
            created.options[&policy_key].value.to_string_value(),
            effective.to_string()
        );
        assert_eq!(created.options[&policy_key].explicit, policy.is_some());
        let topic = Identifier::named(name).unwrap();

        let added = client.create_partitions(&stream, &topic, 1).await;
        if effective.allows_growth() {
            added.unwrap();
        } else {
            assert_policy_error(added.unwrap_err(), &IggyError::PartitionResizeDisabled);
        }
        let grown = if effective.allows_growth() { 3 } else { 2 };
        let details = client.get_topic(&stream, &topic).await.unwrap().unwrap();
        assert_eq!(details.partitions.len(), grown);

        let deleted = client.delete_partitions(&stream, &topic, 1).await;
        if effective.allows_shrink() {
            deleted.unwrap();
        } else {
            assert_policy_error(deleted.unwrap_err(), &IggyError::PartitionResizeDisabled);
        }
        let details = client.get_topic(&stream, &topic).await.unwrap().unwrap();
        assert_eq!(
            details.partitions.len(),
            if effective.allows_shrink() { 2 } else { grown }
        );

        let replacement = if effective == PartitionResizePolicy::Fixed {
            "mutable"
        } else {
            "fixed"
        };
        let updated = client
            .update_topic(
                &stream,
                &topic,
                &TopicUpdateOptions {
                    name: Some("renamed".to_owned()),
                    raw: BTreeMap::from([(
                        topic_option_keys::PARTITION_RESIZE_POLICY.to_owned(),
                        replacement.to_owned(),
                    )]),
                    ..TopicUpdateOptions::default()
                },
            )
            .await;
        assert_policy_error(
            updated.unwrap_err(),
            &IggyError::OptionNotUpdatable(String::new()),
        );
        let details = client.get_topic(&stream, &topic).await.unwrap().unwrap();
        assert_eq!(details.name, name);
        assert_eq!(
            details.options[&policy_key].value.to_string_value(),
            effective.to_string()
        );
        client.delete_topic(&stream, &topic).await.unwrap();
    }

    let refused = client
        .create_topic(
            &stream,
            "grow_only",
            &TopicCreateOptions {
                partitions_count: Some(2),
                partition_resize_policy: Some(PartitionResizePolicy::GrowOnly),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .expect_err("only a geo topic can grow without shrinking");
    assert_policy_error(
        refused,
        &IggyError::InvalidOptionValue(topic_option_keys::PARTITION_RESIZE_POLICY.to_owned()),
    );
    assert!(
        client
            .get_topic(&stream, &Identifier::named("grow_only").unwrap())
            .await
            .unwrap()
            .is_none()
    );
}

fn assert_policy_error(error: IggyError, expected: &IggyError) {
    if let IggyError::HttpResponseError(status, body) = error {
        assert_eq!(status, reqwest::StatusCode::BAD_REQUEST.as_u16());
        let body: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(body["id"], expected.as_code());
        assert_eq!(body["code"], expected.as_string());
    } else {
        assert_eq!(error.as_code(), expected.as_code(), "{error:?}");
    }
}

#[iggy_harness(test_client_transport = [Tcp, Http, Quic, WebSocket])]
async fn given_topic_patch_when_using_each_transport_should_set_reset_and_preserve_provenance(
    harness: &TestHarness,
) {
    let client = harness.root_client().await.unwrap();
    client
        .create_stream("patch-stream", &StreamCreateOptions::default())
        .await
        .unwrap();
    let stream = Identifier::named("patch-stream").unwrap();
    let topic = Identifier::named("patch-topic").unwrap();
    client
        .create_topic(
            &stream,
            "patch-topic",
            &TopicCreateOptions {
                partitions_count: Some(1),
                max_topic_size: Some(MaxTopicSize::from(10 * 1024 * 1024 * 1024u64)),
                durability: iggy_common::Durability::Persisted,
                ..TopicCreateOptions::default()
            },
        )
        .await
        .unwrap();
    let before = client
        .get_topic(&stream, &topic)
        .await
        .unwrap()
        .expect("topic exists");
    let expiry = IggyExpiry::ExpireDuration(IggyDuration::from(60_000_000u64));

    client
        .update_topic(
            &stream,
            &topic,
            &TopicUpdateOptions {
                message_expiry: Some(expiry),
                reset: BTreeSet::from([OptionKey::MaxTopicSize]),
                ..TopicUpdateOptions::default()
            },
        )
        .await
        .unwrap();

    let after = client
        .get_topic(&stream, &topic)
        .await
        .unwrap()
        .expect("topic exists");
    assert_eq!(after.name, "patch-topic");
    let resolved = after.resolved_options();
    assert_eq!(resolved.message_expiry, expiry);
    assert_eq!(
        resolved.max_topic_size,
        MaxTopicSize::from(iggy_common::DEFAULT_MAX_TOPIC_SIZE)
    );
    let option = |key: &str| {
        after
            .options
            .get(&HeaderKey::from_str(key).unwrap())
            .cloned()
    };
    assert!(option(topic_option_keys::MESSAGE_EXPIRY).unwrap().explicit);
    assert!(!option(topic_option_keys::MAX_TOPIC_SIZE).unwrap().explicit);
    for (key, value) in &before.options {
        let name = String::from_utf8_lossy(key.as_bytes()).into_owned();
        if name == topic_option_keys::MESSAGE_EXPIRY || name == topic_option_keys::MAX_TOPIC_SIZE {
            continue;
        }
        assert_eq!(
            after.options.get(key),
            Some(value),
            "{name} must be untouched"
        );
    }
}

#[iggy_harness(test_client_transport = [Tcp, Http, Quic, WebSocket])]
async fn given_stream_or_user_reset_when_updating_should_reject_without_changes(
    harness: &TestHarness,
) {
    let client = harness.root_client().await.unwrap();
    client
        .create_stream("reset-stream", &StreamCreateOptions::default())
        .await
        .unwrap();
    client
        .create_user(
            "reset-user",
            "secret123",
            UserStatus::Active,
            None,
            &UserCreateOptions::default(),
        )
        .await
        .unwrap();
    let stream = Identifier::named("reset-stream").unwrap();
    let user = Identifier::named("reset-user").unwrap();

    // The typed reset is refused by the client, the raw one by the server.
    for patch in [
        StreamUpdateOptions {
            reset: BTreeSet::from([OptionKey::Name]),
            ..StreamUpdateOptions::default()
        },
        StreamUpdateOptions {
            raw_reset: BTreeSet::from([OptionKey::Name.to_string()]),
            ..StreamUpdateOptions::default()
        },
    ] {
        let error = client
            .update_stream(&stream, &patch)
            .await
            .expect_err("a stream column is not resettable");
        assert_policy_error(
            error,
            &IggyError::OptionNotResettable(OptionKey::Name.to_string()),
        );
    }
    let error = client
        .update_stream(
            &stream,
            &StreamUpdateOptions {
                reset: BTreeSet::from([OptionKey::EncryptionKey]),
                ..StreamUpdateOptions::default()
            },
        )
        .await
        .expect_err("a stream key is create only");
    assert_policy_error(
        error,
        &IggyError::OptionNotUpdatable(OptionKey::EncryptionKey.to_string()),
    );
    for key in [OptionKey::Username, OptionKey::Status] {
        for patch in [
            UserUpdateOptions {
                reset: BTreeSet::from([key]),
                ..UserUpdateOptions::default()
            },
            UserUpdateOptions {
                raw_reset: BTreeSet::from([key.to_string()]),
                ..UserUpdateOptions::default()
            },
        ] {
            let error = client
                .update_user(&user, &patch)
                .await
                .expect_err("a user column is not resettable");
            assert_policy_error(error, &IggyError::OptionNotResettable(key.to_string()));
        }
    }

    let stream_details = client.get_stream(&stream).await.unwrap();
    assert_eq!(
        stream_details.expect("stream kept its name").name,
        "reset-stream"
    );
    let user_details = client
        .get_user(&user)
        .await
        .unwrap()
        .expect("user kept its name");
    assert_eq!(user_details.username, "reset-user");
    assert_eq!(user_details.status, UserStatus::Active);
}
