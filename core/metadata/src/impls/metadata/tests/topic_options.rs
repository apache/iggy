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

pub(super) fn update_resource_request(client: u128, body: &[u8]) -> Message<RoutedRequestHeader> {
    let header_size = size_of::<RoutedRequestHeader>();
    let total = header_size + body.len();
    let mut message = Message::<RoutedRequestHeader>::new(total);
    let slice = message.as_mut_slice();
    slice[header_size..total].copy_from_slice(body);
    *bytemuck::checked::from_bytes_mut::<RoutedRequestHeader>(&mut slice[..header_size]) =
        RoutedRequestHeader {
            command: Command::Request,
            operation: Operation::UpdateResource,
            size: u32::try_from(total).unwrap(),
            client,
            session: 1,
            request: 1,
            group: server_common::sharding::METADATA_GROUP,
            ..Default::default()
        };
    message
}

pub(super) fn prepare_topic_with(
    options: &iggy_common::TopicCreateOptions,
) -> Result<PersistedCreateTopicRequest, IggyError> {
    prepare_topic_on(&metadata_plane(), options)
}

fn prepare_topic_on(
    plane: &IggyMetadata<VsrConsensus<NoopBus>, PrepareJournal, (), TestMux>,
    options: &iggy_common::TopicCreateOptions,
) -> Result<PersistedCreateTopicRequest, IggyError> {
    const CLIENT: u128 = 1;
    const SESSION: u64 = 10;
    const ACTING_USER: u32 = 7;
    plane
        .client_table
        .borrow_mut()
        .commit_register(
            CLIENT,
            ACTING_USER,
            [0x5a; 32],
            register_reply(CLIENT, SESSION),
        )
        .expect("register commits");
    let prepare = plane.prepare_request(create_topic_request_with_options(
        CLIENT,
        ACTING_USER,
        WireIdentifier::numeric(0),
        "t",
        1,
        options.to_wire().expect("options encode"),
    ))?;
    let body = &prepare.as_slice()[size_of::<PrepareHeader>()..prepare.header().size as usize];
    Ok(PersistedCreateTopicRequest::decode_from(body)
        .expect("create topic with assignments prepare must decode"))
}

const HOUR_MICROS: u64 = 3_600_000_000;

#[test]
fn given_an_explicit_critical_key_when_preparing_create_topic_should_record_the_marker() {
    let persisted = prepare_topic_with(&iggy_common::TopicCreateOptions {
        segment_max_age: Some(iggy_common::IggyExpiry::from(HOUR_MICROS)),
        ..Default::default()
    })
    .expect("an hour-long age roll is admitted");

    let explicit = resource_options_from_wire(&persisted.request.options, true)
        .expect("explicit block decodes");
    assert_eq!(
        explicit[&HeaderKey::from(OptionKey::CriticalKeys)]
            .value
            .as_bytes(),
        b"segment_max_age"
    );
    let stored = TopicResolvedOptions::from(&explicit);
    assert_eq!(
        stored.runtime.effective_segment_max_age(),
        Some(HOUR_MICROS)
    );

    let unmarked = prepare_topic_with(&iggy_common::TopicCreateOptions::default())
        .expect("a keyless topic is admitted");
    assert!(
        !resource_options_from_wire(&unmarked.request.options, true)
            .expect("explicit block decodes")
            .contains_key(&HeaderKey::from(OptionKey::CriticalKeys)),
        "a topic setting no critical key carries no marker"
    );
}

#[test]
fn given_an_age_roll_with_preallocated_segments_when_preparing_should_refuse_it() {
    let refused = prepare_topic_with(&iggy_common::TopicCreateOptions {
        segment_max_age: Some(iggy_common::IggyExpiry::from(HOUR_MICROS)),
        preallocate_segments: Some(true),
        ..Default::default()
    });
    assert_eq!(
        refused.err(),
        Some(IggyError::InvalidOptionValue("segment_max_age".to_owned()))
    );

    assert!(
        prepare_topic_with(&iggy_common::TopicCreateOptions {
            segment_max_age: Some(iggy_common::IggyExpiry::NeverExpire),
            preallocate_segments: Some(true),
            ..Default::default()
        })
        .is_ok(),
        "preallocation with segments rolled by size alone stays admitted"
    );
}

#[test]
fn given_an_age_roll_below_ten_minutes_when_preparing_should_refuse_it() {
    let nine_minutes = iggy_common::MIN_SEGMENT_MAX_AGE - 60_000_000;
    assert_eq!(
        prepare_topic_with(&iggy_common::TopicCreateOptions {
            segment_max_age: Some(iggy_common::IggyExpiry::from(nine_minutes)),
            ..Default::default()
        })
        .err(),
        Some(IggyError::InvalidOptionValue("segment_max_age".to_owned()))
    );
    assert!(
        prepare_topic_with(&iggy_common::TopicCreateOptions {
            segment_max_age: Some(iggy_common::IggyExpiry::from(
                iggy_common::MIN_SEGMENT_MAX_AGE
            )),
            ..Default::default()
        })
        .is_ok()
    );
}

#[test]
fn given_tiered_storage_when_preparing_create_topic_should_admit_on_only_in_a_ready_cluster() {
    let tiered = |enabled: Option<bool>| iggy_common::TopicCreateOptions {
        tiered_storage: enabled,
        ..Default::default()
    };
    for cluster_ready in [false, true] {
        let prepare = |enabled: Option<bool>| {
            let plane = metadata_plane();
            plane.observe_tiered_storage_readiness(cluster_ready);
            prepare_topic_on(&plane, &tiered(enabled))
        };
        match prepare(Some(true)) {
            Ok(persisted) => {
                assert!(cluster_ready, "an unready cluster admitted a tiered topic");
                let explicit = resource_options_from_wire(&persisted.request.options, true)
                    .expect("explicit block decodes");
                assert!(TopicResolvedOptions::from(&explicit).tiered_storage);
            }
            Err(error) => {
                assert!(!cluster_ready, "a ready cluster refused a tiered topic");
                assert_eq!(error, IggyError::FeatureUnavailable);
            }
        }
        assert!(prepare(Some(false)).is_ok(), "ready {cluster_ready}");
        assert!(prepare(None).is_ok(), "ready {cluster_ready}");
    }
    assert_eq!(
        prepare_topic_with(&tiered(Some(true))).err(),
        Some(IggyError::FeatureUnavailable),
        "a primary that was told nothing refuses"
    );

    let persisted = prepare_topic_with(&tiered(Some(false)))
        .expect("a topic that states it is not tiered is admitted");
    let explicit = resource_options_from_wire(&persisted.request.options, true)
        .expect("explicit block decodes");
    assert_eq!(
        explicit[&HeaderKey::from(OptionKey::CriticalKeys)]
            .value
            .as_bytes(),
        b"tiered_storage"
    );
    assert!(!TopicResolvedOptions::from(&explicit).tiered_storage);
}

#[test]
fn given_a_topic_type_when_preparing_create_topic_should_admit_geo_only_in_a_ready_cluster() {
    let typed = |topic_type: Option<TopicType>, geo_mode: Option<GeoMode>| {
        iggy_common::TopicCreateOptions {
            topic_type,
            geo_mode,
            ..Default::default()
        }
    };
    for cluster_ready in [false, true] {
        let plane = metadata_plane();
        plane.observe_tiered_storage_readiness(cluster_ready);
        for geo_mode in [None, Some(GeoMode::Geo), Some(GeoMode::GeoTiered)] {
            let admitted = prepare_topic_on(&plane, &typed(Some(TopicType::Geo), geo_mode));
            if cluster_ready {
                assert!(admitted.is_ok(), "mode {geo_mode:?}: {admitted:?}");
            } else {
                assert_eq!(
                    admitted.err(),
                    Some(IggyError::FeatureUnavailable),
                    "mode {geo_mode:?}"
                );
            }
        }
        for (refused, key) in [
            (
                iggy_common::TopicCreateOptions {
                    tiered_storage: Some(true),
                    ..typed(Some(TopicType::Geo), None)
                },
                "tiered_storage",
            ),
            (
                iggy_common::TopicCreateOptions {
                    partition_resize_policy: Some(PartitionResizePolicy::Mutable),
                    ..typed(Some(TopicType::Geo), None)
                },
                "partition_resize_policy",
            ),
        ] {
            assert_eq!(
                prepare_topic_on(&plane, &refused).err(),
                Some(IggyError::InvalidOptionValue(key.to_owned())),
                "ready {cluster_ready}"
            );
        }
    }
    for topic_type in [None, Some(TopicType::Normal)] {
        for geo_mode in [GeoMode::Geo, GeoMode::GeoTiered] {
            assert_eq!(
                prepare_topic_with(&typed(topic_type, Some(geo_mode))).err(),
                Some(IggyError::InvalidOptionValue("geo_mode".to_owned())),
                "{topic_type:?} with {geo_mode}"
            );
        }
    }

    let persisted = prepare_topic_with(&typed(None, None)).expect("a default topic is admitted");
    let explicit = resource_options_from_wire(&persisted.request.options, true)
        .expect("explicit block decodes");
    let derived = resource_options_from_wire(&persisted.derived_options, false)
        .expect("derived block decodes");
    assert!(!explicit.contains_key(&HeaderKey::from(OptionKey::TopicType)));
    assert!(!explicit.contains_key(&HeaderKey::from(OptionKey::CriticalKeys)));
    assert_eq!(
        derived[&HeaderKey::from(OptionKey::TopicType)]
            .value
            .as_bytes(),
        b"normal"
    );
    assert!(!derived.contains_key(&HeaderKey::from(OptionKey::GeoMode)));
    let mut stored = derived;
    stored.extend(explicit);
    let resolved = TopicResolvedOptions::from(&stored);
    assert_eq!(resolved.topic_type, TopicType::Normal);
    assert_eq!(resolved.geo_mode, None);

    let stated = prepare_topic_with(&typed(Some(TopicType::Normal), None))
        .expect("a topic that states it is normal is admitted");
    assert_eq!(
        resource_options_from_wire(&stated.request.options, true).expect("explicit block decodes")
            [&HeaderKey::from(OptionKey::CriticalKeys)]
            .value
            .as_bytes(),
        b"topic_type"
    );
}

#[test]
fn given_a_ready_cluster_when_preparing_a_geo_topic_should_store_its_mode_grow_only_partitions_and_both_critical_keys()
 {
    let plane = metadata_plane();
    plane.observe_tiered_storage_readiness(true);
    let persisted = prepare_topic_on(
        &plane,
        &iggy_common::TopicCreateOptions {
            topic_type: Some(TopicType::Geo),
            ..Default::default()
        },
    )
    .expect("a ready cluster admits a geo topic");
    let explicit = resource_options_from_wire(&persisted.request.options, true)
        .expect("explicit block decodes");
    let derived = resource_options_from_wire(&persisted.derived_options, false)
        .expect("derived block decodes");
    assert_eq!(
        explicit[&HeaderKey::from(OptionKey::CriticalKeys)]
            .value
            .as_bytes(),
        b"geo_mode,topic_type"
    );
    assert!(!explicit.contains_key(&HeaderKey::from(OptionKey::GeoMode)));
    assert_eq!(
        derived[&HeaderKey::from(OptionKey::GeoMode)]
            .value
            .as_bytes(),
        b"geo"
    );
    assert_eq!(
        derived[&HeaderKey::from(OptionKey::PartitionResizePolicy)]
            .value
            .as_bytes(),
        b"grow_only"
    );
    let mut stored = derived;
    stored.extend(explicit);
    assert_eq!(check_critical_options(&stored), Ok(()));
    let resolved = TopicResolvedOptions::from(&stored);
    assert_eq!(resolved.geo_mode, Some(GeoMode::Geo));
    assert_eq!(
        resolved.partition_resize_policy,
        PartitionResizePolicy::GrowOnly
    );
    assert!(resolved.runtime.places_batches);
}

#[test]
fn given_a_geo_link_topic_when_preparing_create_topic_should_need_an_origin_and_a_ready_cluster() {
    let geo_link = |tiered_storage: Option<bool>| iggy_common::TopicCreateOptions {
        topic_type: Some(TopicType::Geo),
        geo_mode: Some(GeoMode::GeoLink),
        tiered_storage,
        ..Default::default()
    };
    for (cluster_ready, has_origin, expected) in [
        (true, true, None),
        (false, true, Some(IggyError::FeatureUnavailable)),
        (true, false, Some(IggyError::InvalidConfiguration)),
        (false, false, Some(IggyError::InvalidConfiguration)),
    ] {
        let plane = metadata_plane();
        plane.observe_tiered_storage_readiness(cluster_ready);
        plane.set_geo_origin_configured(has_origin);
        for tiered_storage in [None, Some(true)] {
            assert_eq!(
                prepare_topic_on(&plane, &geo_link(tiered_storage)).err(),
                expected,
                "ready {cluster_ready}, origin {has_origin}, tiered {tiered_storage:?}"
            );
        }
        assert_eq!(
            prepare_topic_on(&plane, &geo_link(Some(false))).err(),
            Some(IggyError::InvalidOptionValue("tiered_storage".to_owned())),
            "ready {cluster_ready}, origin {has_origin}"
        );
        // The `geo` mode asks nothing of the origin here: a cluster without
        // one admits it as before.
        assert_eq!(
            prepare_topic_on(
                &plane,
                &iggy_common::TopicCreateOptions {
                    topic_type: Some(TopicType::Geo),
                    ..Default::default()
                }
            )
            .is_ok(),
            cluster_ready,
            "geo, ready {cluster_ready}, origin {has_origin}"
        );
    }
}

#[test]
fn given_a_ready_cluster_with_an_origin_when_preparing_a_geo_link_topic_should_store_a_tiered_persisted_local_log()
 {
    let plane = metadata_plane();
    plane.observe_tiered_storage_readiness(true);
    plane.set_geo_origin_configured(true);
    let persisted = prepare_topic_on(
        &plane,
        &iggy_common::TopicCreateOptions {
            topic_type: Some(TopicType::Geo),
            geo_mode: Some(GeoMode::GeoLink),
            ..Default::default()
        },
    )
    .expect("a ready cluster with an origin admits a geo_link topic");
    let explicit = resource_options_from_wire(&persisted.request.options, true)
        .expect("explicit block decodes");
    let derived = resource_options_from_wire(&persisted.derived_options, false)
        .expect("derived block decodes");
    assert_eq!(
        explicit[&HeaderKey::from(OptionKey::CriticalKeys)]
            .value
            .as_bytes(),
        b"geo_mode,topic_type"
    );
    assert_eq!(
        explicit[&HeaderKey::from(OptionKey::GeoMode)]
            .value
            .as_bytes(),
        b"geo_link"
    );
    assert!(!explicit.contains_key(&HeaderKey::from(OptionKey::TieredStorage)));
    assert!(!explicit.contains_key(&HeaderKey::from(OptionKey::Durability)));
    assert_eq!(
        derived[&HeaderKey::from(OptionKey::TieredStorage)].value,
        HeaderValue::from(true)
    );
    for key in Durability::KEYS {
        assert_eq!(
            derived[&HeaderKey::from(key)].value.as_bytes(),
            b"persisted",
            "{key}"
        );
    }
    let mut stored = derived;
    stored.extend(explicit);
    assert_eq!(check_critical_options(&stored), Ok(()));
    let resolved = TopicResolvedOptions::from(&stored);
    assert_eq!(resolved.geo_mode, Some(GeoMode::GeoLink));
    assert!(resolved.tiered_storage);
    assert_eq!(
        resolved.partition_resize_policy,
        PartitionResizePolicy::GrowOnly
    );
    let runtime = resolved.runtime;
    assert!(runtime.tiered_storage && runtime.geo_topic && runtime.geo_link_origin);
    assert!(!runtime.places_batches && !runtime.geo_link_shadow);
    assert!(!runtime.awaits_topic_object());
    assert_eq!(runtime.durability, Durability::Persisted);
    assert_eq!(runtime.consumer_offset_durability, Durability::Persisted);
}

#[test]
fn given_a_geo_topic_naming_a_durability_when_preparing_should_ignore_it_and_derive_persisted() {
    for (named, geo_mode) in [Durability::Replicated, Durability::Persisted]
        .into_iter()
        .flat_map(|named| {
            [None, Some(GeoMode::Geo), Some(GeoMode::GeoTiered)].map(|mode| (named, mode))
        })
    {
        let plane = metadata_plane();
        plane.observe_tiered_storage_readiness(true);
        let persisted = prepare_topic_on(
            &plane,
            &iggy_common::TopicCreateOptions {
                topic_type: Some(TopicType::Geo),
                geo_mode,
                durability: named,
                consumer_offset_durability: named,
                ..Default::default()
            },
        )
        .expect("a ready cluster admits a geo topic");
        let explicit = resource_options_from_wire(&persisted.request.options, true)
            .expect("explicit block decodes");
        let derived = resource_options_from_wire(&persisted.derived_options, false)
            .expect("derived block decodes");
        for key in Durability::KEYS {
            let key = HeaderKey::from(key);
            assert!(
                !explicit.contains_key(&key),
                "{geo_mode:?} {named} {key:?} is ignored"
            );
            assert_eq!(
                derived.get(&key),
                Some(&OptionValue::derived(
                    Durability::Persisted.encode().unwrap()
                )),
                "{geo_mode:?} {named} {key:?}"
            );
        }
    }

    let normal = prepare_topic_with(&iggy_common::TopicCreateOptions::default())
        .expect("a normal topic is admitted");
    let explicit =
        resource_options_from_wire(&normal.request.options, true).expect("explicit block decodes");
    for key in Durability::KEYS {
        let key = HeaderKey::from(key);
        assert_eq!(
            explicit.get(&key),
            Some(&OptionValue::explicit(
                Durability::Replicated.encode().unwrap()
            )),
            "a normal topic keeps the {key:?} it names"
        );
    }
}

#[test]
fn given_local_retention_above_the_topic_retention_when_preparing_create_topic_should_refuse_it() {
    const GIB: u64 = 1 << 30;
    assert_eq!(
        prepare_topic_with(&iggy_common::TopicCreateOptions {
            message_expiry: Some(iggy_common::IggyExpiry::from(HOUR_MICROS)),
            local_retention_age: Some(iggy_common::IggyExpiry::from(2 * HOUR_MICROS)),
            ..Default::default()
        })
        .err(),
        Some(IggyError::InvalidOptionValue(
            "local_retention_age".to_owned()
        ))
    );
    assert_eq!(
        prepare_topic_with(&iggy_common::TopicCreateOptions {
            max_topic_size: Some(iggy_common::MaxTopicSize::from(2 * GIB)),
            local_retention_size: Some(iggy_common::MaxTopicSize::from(4 * GIB)),
            ..Default::default()
        })
        .err(),
        Some(IggyError::InvalidOptionValue(
            "local_retention_size".to_owned()
        ))
    );

    let persisted = prepare_topic_with(&iggy_common::TopicCreateOptions {
        message_expiry: Some(iggy_common::IggyExpiry::from(2 * HOUR_MICROS)),
        local_retention_age: Some(iggy_common::IggyExpiry::from(HOUR_MICROS)),
        max_topic_size: Some(iggy_common::MaxTopicSize::from(4 * GIB)),
        local_retention_size: Some(iggy_common::MaxTopicSize::from(2 * GIB)),
        ..Default::default()
    })
    .expect("a local retention within the topic retention is admitted");
    let stored = TopicResolvedOptions::from(
        &resource_options_from_wire(&persisted.request.options, true)
            .expect("explicit block decodes"),
    );
    assert_eq!(
        stored.local_retention_age,
        iggy_common::IggyExpiry::from(HOUR_MICROS)
    );
    assert_eq!(
        stored.local_retention_size,
        iggy_common::MaxTopicSize::from(2 * GIB)
    );

    // The one-day default is above this expiry and yields to it.
    assert!(
        prepare_topic_with(&iggy_common::TopicCreateOptions {
            message_expiry: Some(iggy_common::IggyExpiry::from(HOUR_MICROS)),
            ..Default::default()
        })
        .is_ok()
    );
}

#[test]
fn given_a_read_ahead_above_an_eighth_of_the_read_cache_when_preparing_create_topic_should_refuse_it()
 {
    const MIB: u64 = 1 << 20;
    let read_cache = |size: u64, read_ahead: u64| iggy_common::TopicCreateOptions {
        read_cache: iggy_common::TopicReadCache {
            size: Some(iggy_common::IggyByteSize::from(size)),
            read_ahead: Some(iggy_common::IggyByteSize::from(read_ahead)),
        },
        ..Default::default()
    };
    assert_eq!(
        prepare_topic_with(&read_cache(8 * MIB, 2 * MIB)).err(),
        Some(IggyError::InvalidOptionValue("read_ahead".to_owned()))
    );

    let persisted = prepare_topic_with(&read_cache(0, 2 * MIB))
        .expect("a topic that caches nothing has no readahead to bound");
    let stored = TopicResolvedOptions::from(
        &resource_options_from_wire(&persisted.request.options, true)
            .expect("explicit block decodes"),
    );
    assert_eq!(
        stored.read_cache,
        iggy_common::TopicReadCache {
            size: Some(iggy_common::IggyByteSize::from(0u64)),
            read_ahead: Some(iggy_common::IggyByteSize::from(2 * MIB)),
        }
    );
    assert!(prepare_topic_with(&read_cache(8 * MIB, MIB)).is_ok());
}

#[test]
fn given_tiered_storage_when_resolving_a_topic_update_should_admit_on_only_in_a_ready_cluster() {
    let update = |set: &[(OptionKey, &str)], cluster_ready: bool| {
        let patch = TopicUpdateOptions {
            raw: set
                .iter()
                .map(|(key, value)| (key.to_string(), (*value).to_owned()))
                .collect(),
            ..TopicUpdateOptions::default()
        }
        .to_patch()
        .unwrap();
        resolve_update_resource(
            &UpdateResourceRequest {
                target: ResourceTarget::Topic {
                    stream_id: WireIdentifier::numeric(0),
                    topic_id: WireIdentifier::numeric(0),
                },
                reset: patch.reset,
                options: patch.set,
            },
            cluster_ready,
        )
        .map(|(operation, _)| operation)
    };
    let enable = [(OptionKey::TieredStorage, "true")];

    assert_eq!(update(&enable, false), Err(IggyError::FeatureUnavailable));
    assert_eq!(update(&enable, true), Ok(Operation::UpdateTopicResolved));
    for cluster_ready in [false, true] {
        assert_eq!(
            update(&[(OptionKey::TieredStorage, "false")], cluster_ready),
            Err(IggyError::OptionNotUpdatable("tiered_storage".to_owned())),
            "ready {cluster_ready}"
        );
        assert_eq!(
            update(&[(OptionKey::MessageExpiry, "1h")], cluster_ready),
            Ok(Operation::UpdateTopicResolved),
            "ready {cluster_ready}"
        );
    }
}

#[test]
fn given_a_tiered_storage_patch_when_the_primary_prepares_it_should_follow_the_cluster_verdict() {
    const CLIENT: u128 = 1;
    let enable = || {
        let patch = TopicUpdateOptions {
            raw: BTreeMap::from([(OptionKey::TieredStorage.to_string(), "true".to_owned())]),
            ..TopicUpdateOptions::default()
        }
        .to_patch()
        .unwrap();
        update_resource_request(
            CLIENT,
            &UpdateResourceRequest {
                target: ResourceTarget::Topic {
                    stream_id: WireIdentifier::numeric(0),
                    topic_id: WireIdentifier::numeric(0),
                },
                reset: patch.reset,
                options: patch.set,
            }
            .to_bytes(),
        )
    };
    let plane = metadata_plane();
    plane
        .client_table
        .borrow_mut()
        .commit_register(CLIENT, 7, [0x5a; 32], register_reply(CLIENT, 10))
        .expect("register commits");

    let refused = plane.prepare_request(enable()).err();
    assert_eq!(refused, Some(IggyError::FeatureUnavailable));
    assert!(
        refused.as_ref().is_some_and(is_admission_refusal),
        "the client gets the refusal as a reply and keeps its session"
    );
    plane.observe_tiered_storage_readiness(true);
    assert_eq!(
        plane
            .prepare_request(enable())
            .map(|prepare| prepare.header().operation),
        Ok(Operation::UpdateTopicResolved)
    );
    plane.observe_tiered_storage_readiness(false);
    assert_eq!(
        plane.prepare_request(enable()).err(),
        Some(IggyError::FeatureUnavailable)
    );
}

#[test]
fn given_a_cluster_verdict_when_the_metadata_view_changes_should_stop_admitting() {
    let mut metadata = placement_metadata();
    assert!(!metadata.tiered_storage_cluster_ready());
    metadata.observe_tiered_storage_readiness(true);
    assert!(metadata.tiered_storage_cluster_ready());

    metadata.consensus.as_mut().unwrap().set_view(1);
    assert!(
        !metadata.tiered_storage_cluster_ready(),
        "a verdict from the previous view admits nothing"
    );
}

#[test]
fn given_keyless_create_topic_when_preparing_should_derive_every_catalog_default() {
    const CLIENT: u128 = 1;
    const SESSION: u64 = 10;
    const ACTING_USER: u32 = 7;
    let plane = metadata_plane();
    plane
        .client_table
        .borrow_mut()
        .commit_register(
            CLIENT,
            ACTING_USER,
            [0x5a; 32],
            register_reply(CLIENT, SESSION),
        )
        .expect("register commits");

    let prepare = plane
        .prepare_request(create_topic_request(CLIENT, ACTING_USER))
        .expect("CreateTopic is client-allowed");
    let body = &prepare.as_slice()[size_of::<PrepareHeader>()..prepare.header().size as usize];
    let persisted = PersistedCreateTopicRequest::decode_from(body)
        .expect("create topic with assignments prepare must decode");
    let derived = resource_options_from_wire(&persisted.derived_options, false)
        .expect("derived block decodes");
    let mut expected = ResourceOptions::new();
    for descriptor in descriptors_for(OptionsScope::Topic)
        .filter(|descriptor| descriptor.storage == OptionStorage::Map)
    {
        if let Some(default) = descriptor.default_value().expect("default encodes") {
            expected.insert(
                HeaderKey::from(descriptor.key),
                OptionValue::derived(default),
            );
        }
    }
    assert!(!expected.is_empty(), "the topic catalog has defaulted rows");
    // The factor default is lowered to this single-node cluster.
    expected.insert(
        HeaderKey::from(OptionKey::ReplicationFactor),
        OptionValue::derived(HeaderValue::from(1u32)),
    );
    assert_eq!(derived, expected);
    assert!(
        persisted
            .partitions
            .iter()
            .all(|partition| partition.members == [0]),
        "every partition lists the one node"
    );
}

#[test]
fn given_plaintext_stream_key_when_preparing_create_stream_should_refuse_before_replication() {
    const CLIENT: u128 = 1;
    const SESSION: u64 = 10;
    const ACTING_USER: u32 = 7;
    let plane = metadata_plane();
    plane
        .client_table
        .borrow_mut()
        .commit_register(
            CLIENT,
            ACTING_USER,
            [0x5a; 32],
            register_reply(CLIENT, SESSION),
        )
        .expect("register commits");
    let mut options = ResourceOptions::new();
    options.insert(
        HeaderKey::from(OptionKey::EncryptionKey),
        OptionValue::explicit(
            HeaderValue::try_from([7u8; 32].as_slice()).expect("raw key encodes"),
        ),
    );
    let options =
        resource_options_to_wire(&options, OptionsProvenance::All).expect("options encode");

    let Err(refusal) =
        plane.prepare_request(create_stream_request_with(CLIENT, 1, "secrets", options))
    else {
        panic!("a plaintext stream key must not be sealed into a prepare");
    };

    assert!(
        matches!(
            &refusal,
            IggyError::InvalidOptionValue(key) if *key == OptionKey::EncryptionKey.to_string()
        ),
        "expected the plaintext key refusal, got {refusal:?}"
    );
}

#[test]
fn given_wrap_set_no_primary_key_opens_when_preparing_create_stream_should_refuse_before_replication()
 {
    const CLIENT: u128 = 1;
    const SESSION: u64 = 10;
    const ACTING_USER: u32 = 7;
    let primary_keys = Arc::new(
        ServerKeyContext::from_config("/rvT1xP4V8u1EAhk4xDdqzqM2UOPXyy9XYkl4uRShgE=", &[], true)
            .expect("valid key"),
    );
    let stranger_keys =
        ServerKeyContext::from_config("AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=", &[], true)
            .expect("valid key");
    let plane = metadata_plane().with_stream_key_context(Arc::clone(&primary_keys));
    plane
        .client_table
        .borrow_mut()
        .commit_register(
            CLIENT,
            ACTING_USER,
            [0x5a; 32],
            register_reply(CLIENT, SESSION),
        )
        .expect("register commits");
    let wrapped_under = |keys: &ServerKeyContext| {
        let set = keys
            .wrap_set(
                &StreamEncryptionKey::try_from([7u8; 32].as_slice()).expect("32 bytes"),
                StreamKeyOrigin::Server,
            )
            .expect("wraps");
        let mut options = ResourceOptions::new();
        options.insert(
            HeaderKey::from(OptionKey::EncryptionKeyWrapped),
            OptionValue::explicit(HeaderValue::try_from(set.as_ref()).expect("fits")),
        );
        options.insert(
            HeaderKey::from(OptionKey::CriticalKeys),
            OptionValue::explicit(
                critical_keys_marker(&[OptionKey::EncryptionKeyWrapped]).expect("marker"),
            ),
        );
        resource_options_to_wire(&options, OptionsProvenance::All).expect("options encode")
    };

    let Err(refusal) = plane.prepare_request(create_stream_request_with(
        CLIENT,
        1,
        "stranger",
        wrapped_under(&stranger_keys),
    )) else {
        panic!("a wrap set the primary cannot open must not be sealed into a prepare");
    };

    assert_eq!(
        refusal.as_code(),
        IggyError::StreamEncryptionUnavailable.as_code()
    );
    assert!(
        plane
            .prepare_request(create_stream_request_with(
                CLIENT,
                2,
                "own",
                wrapped_under(&primary_keys),
            ))
            .is_ok()
    );
}
