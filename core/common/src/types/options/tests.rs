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
use strum::IntoEnumIterator;

#[test]
fn given_any_single_reset_when_patching_should_match_server_admission() {
    let context = OptionAdmissionContext::default();
    for scope in [
        OptionsScope::Topic,
        OptionsScope::Stream,
        OptionsScope::User,
    ] {
        for key in OptionKey::iter() {
            let typed = options_patch(
                scope,
                &ResourceOptions::new(),
                &BTreeSet::from([key]),
                &BTreeSet::new(),
                false,
            );
            let server = admit(
                scope,
                OptionOperation::Update,
                &WireOptions::empty(),
                &[key.to_string()],
                &context,
            );
            assert_eq!(
                typed.as_ref().err().map(IggyError::as_code),
                server.as_ref().err().map(IggyError::as_code),
                "{scope:?} reset of {key}"
            );
        }
    }
}

#[test]
fn given_raw_key_named_reset_when_building_update_body_should_refuse_unsupported_key() {
    let update = TopicUpdateOptions {
        raw: BTreeMap::from([(RESET_FIELD.to_owned(), "x".to_owned())]),
        ..TopicUpdateOptions::default()
    };
    assert_eq!(
        update.to_update_body(),
        Err(IggyError::UnsupportedOptionKey(RESET_FIELD.to_owned()))
    );
}

#[test]
fn given_raw_reset_when_patching_should_send_it_for_the_server_to_decide() {
    let update = TopicUpdateOptions {
        reset: BTreeSet::from([OptionKey::MessageExpiry]),
        raw_reset: BTreeSet::from(["future_key".to_owned(), "segment_size".to_owned()]),
        ..TopicUpdateOptions::default()
    };
    let names: Vec<String> = update
        .to_patch()
        .expect("the server decides raw resets")
        .reset
        .iter()
        .map(|name| name.as_str().to_owned())
        .collect();
    assert_eq!(names, ["future_key", "message_expiry", "segment_size"]);
    assert_eq!(
        update.to_update_body().expect("body builds").reset,
        BTreeSet::from([
            "future_key".to_owned(),
            "message_expiry".to_owned(),
            "segment_size".to_owned()
        ])
    );
    let overlapping = TopicUpdateOptions {
        raw: BTreeMap::from([("future_key".to_owned(), "1".to_owned())]),
        raw_reset: BTreeSet::from(["future_key".to_owned()]),
        ..TopicUpdateOptions::default()
    };
    assert_eq!(overlapping.to_patch(), Err(IggyError::InvalidCommand));
}

#[test]
fn given_patch_failing_several_checks_when_patching_should_report_the_admission_category() {
    let read_only_raw = StreamUpdateOptions {
        reset: BTreeSet::from([OptionKey::Name]),
        raw: BTreeMap::from([(
            OptionKey::EncryptionKeySource.to_string(),
            "none".to_owned(),
        )]),
        ..StreamUpdateOptions::default()
    };
    let patch = read_only_raw
        .to_patch()
        .expect("the server decides raw keys");
    let reset: Vec<String> = patch
        .reset
        .iter()
        .map(|name| name.as_str().to_owned())
        .collect();
    assert_eq!(
        admit(
            OptionsScope::Stream,
            OptionOperation::Update,
            &patch.set,
            &reset,
            &OptionAdmissionContext::default(),
        )
        .err(),
        Some(IggyError::ReadOnlyOption(
            OptionKey::EncryptionKeySource.to_string()
        ))
    );
    let bad_name_and_reset = TopicUpdateOptions {
        name: Some(String::new()),
        reset: BTreeSet::from([OptionKey::SegmentSize]),
        ..TopicUpdateOptions::default()
    };
    assert_eq!(
        bad_name_and_reset.to_patch(),
        Err(IggyError::OptionNotUpdatable(
            OptionKey::SegmentSize.to_string()
        ))
    );
    let bad_name = TopicUpdateOptions {
        name: Some("n".repeat(256)),
        ..TopicUpdateOptions::default()
    };
    assert_eq!(bad_name.to_patch(), Err(IggyError::InvalidTopicName));
    let short_username = UserUpdateOptions {
        username: Some("a".to_owned()),
        ..UserUpdateOptions::default()
    };
    assert_eq!(short_username.to_patch(), Err(IggyError::InvalidUsername));
}

#[test]
fn given_every_topic_catalog_row_when_creating_should_parse_store_and_default_it() {
    let derived = derived_defaults(OptionsScope::Topic, &ResourceOptions::new())
        .expect("derived defaults build");
    let unset = TopicResolvedOptions::from(&ResourceOptions::new());
    for descriptor in descriptors_for(OptionsScope::Topic).filter(|descriptor| {
        descriptor.storage == OptionStorage::Map
            && descriptor.visibility == OptionVisibility::Public
    }) {
        let key = HeaderKey::from(descriptor.key);
        // A server setting decides the replication factor's default, and
        // only a geo topic has a mode, so the catalog derives neither and
        // admission stores the resolved value. A geo topic's durations
        // and a topic's read cache settings stay unset, for each node to
        // apply its own setting.
        let Some(default) = descriptor.default_value().expect("default encodes") else {
            assert!(
                matches!(
                    descriptor.key,
                    OptionKey::ReplicationFactor | OptionKey::GeoMode
                ) || descriptor.key.is_geo_updatable(),
                "{} has no default",
                descriptor.key
            );
            assert!(!derived.contains_key(&key));
            continue;
        };
        let stored = ResourceOptions::from([(key.clone(), OptionValue::explicit(default.clone()))]);
        let block =
            crate::wire_conversions::resource_options_to_wire(&stored, OptionsProvenance::All)
                .expect("block encodes");
        let parsed = TopicCreateOptions::parse(&block).expect("create parses every topic key");
        let explicit = crate::wire_conversions::resource_options_from_wire(
            &parsed
                .to_explicit_wire(|_| true)
                .expect("explicit block encodes"),
            true,
        )
        .expect("explicit block decodes");
        assert_eq!(
            explicit.get(&key).map(|option| &option.value),
            Some(&default),
            "create stores {}",
            descriptor.key
        );
        assert_eq!(
            derived.get(&key).map(|option| &option.value),
            Some(&default),
            "create derives the catalog default of {}",
            descriptor.key
        );
        let resolved = TopicResolvedOptions::from(&stored);
        assert_eq!(
            (
                resolved.compression_algorithm,
                resolved.message_expiry,
                resolved.max_topic_size,
                resolved.partition_resize_policy,
                resolved.runtime.durability,
                resolved.runtime.consumer_offset_durability,
                resolved.runtime.effective_segment_size(),
                resolved.topic_type,
                resolved.geo_mode,
            ),
            (
                unset.compression_algorithm,
                unset.message_expiry,
                unset.max_topic_size,
                unset.partition_resize_policy,
                unset.runtime.durability,
                unset.runtime.consumer_offset_durability,
                unset.runtime.effective_segment_size(),
                unset.topic_type,
                unset.geo_mode,
            ),
            "reads resolve an absent {} to its catalog default",
            descriptor.key
        );
    }
}

#[test]
fn given_stream_create_options_with_keys_when_debugging_should_redact_them() {
    let options = StreamCreateOptions {
        encryption_key: Some(
            StreamEncryptionKey::try_from([7u8; 32].as_slice()).expect("32-byte key"),
        ),
        raw: BTreeMap::from([(
            OptionKey::EncryptionKey.to_string(),
            "c2VjcmV0LXNlY3JldA==".to_owned(),
        )]),
    };
    let rendered = format!("{options:?}");
    assert!(
        !rendered.contains("c2VjcmV0") && !rendered.contains("7, 7"),
        "{rendered}"
    );
}

fn stored_topic(explicit: &[(OptionKey, u64)]) -> ResourceOptions {
    let explicit: ResourceOptions = explicit
        .iter()
        .map(|(key, value)| {
            (
                HeaderKey::from(*key),
                OptionValue::explicit(HeaderValue::from(*value)),
            )
        })
        .collect();
    let mut stored = derived_defaults(OptionsScope::Topic, &explicit).unwrap();
    stored.extend(explicit);
    stored
}

const HOUR: u64 = 3_600_000_000;
const GIB: u64 = 1 << 30;

#[test]
fn given_explicit_local_retention_age_when_above_a_finite_expiry_should_refuse_it() {
    let age = OptionKey::LocalRetentionAge;
    let expiry = OptionKey::MessageExpiry;
    let refused = Err(IggyError::InvalidOptionValue(
        topic_option_keys::LOCAL_RETENTION_AGE.to_string(),
    ));

    assert_eq!(
        validate_local_retention(&stored_topic(&[(age, 2 * HOUR), (expiry, HOUR)])),
        refused
    );
    // Never is above every finite expiry.
    assert_eq!(
        validate_local_retention(&stored_topic(&[(age, u64::MAX), (expiry, HOUR)])),
        refused
    );
    for accepted in [
        stored_topic(&[(age, HOUR), (expiry, HOUR)]),
        stored_topic(&[(age, 2 * HOUR)]),
        stored_topic(&[(age, u64::MAX), (expiry, u64::MAX)]),
        // The one-day default is above this expiry, and it is not refused.
        stored_topic(&[(expiry, HOUR)]),
        stored_topic(&[]),
    ] {
        assert_eq!(validate_local_retention(&accepted), Ok(()));
    }
}

#[test]
fn given_explicit_local_retention_size_when_above_a_finite_topic_size_should_refuse_it() {
    let local = OptionKey::LocalRetentionSize;
    let cap = OptionKey::MaxTopicSize;
    let refused = Err(IggyError::InvalidOptionValue(
        topic_option_keys::LOCAL_RETENTION_SIZE.to_string(),
    ));

    assert_eq!(
        validate_local_retention(&stored_topic(&[(local, 2 * GIB), (cap, GIB)])),
        refused
    );
    assert_eq!(
        validate_local_retention(&stored_topic(&[(local, u64::MAX), (cap, GIB)])),
        refused
    );
    for accepted in [
        stored_topic(&[(local, GIB), (cap, GIB)]),
        stored_topic(&[(local, 2 * GIB)]),
        // The unlimited default is above this cap, and it is not refused.
        stored_topic(&[(cap, GIB)]),
    ] {
        assert_eq!(validate_local_retention(&accepted), Ok(()));
    }
}

#[test]
fn given_local_retention_when_resolving_should_never_exceed_the_topic_retention() {
    let resolved = TopicResolvedOptions::from(&stored_topic(&[]));
    assert!(!resolved.tiered_storage);
    assert_eq!(
        resolved.local_retention_age,
        IggyExpiry::from(DEFAULT_LOCAL_RETENTION_AGE)
    );
    assert_eq!(resolved.local_retention_size, MaxTopicSize::Unlimited);

    // The defaults yield to a shorter expiry and a smaller cap.
    let resolved = TopicResolvedOptions::from(&stored_topic(&[
        (OptionKey::MessageExpiry, HOUR),
        (OptionKey::MaxTopicSize, GIB),
    ]));
    assert_eq!(resolved.local_retention_age, IggyExpiry::from(HOUR));
    assert_eq!(resolved.local_retention_size, MaxTopicSize::from(GIB));

    // So does an explicit value that two racing updates left above them.
    let resolved = TopicResolvedOptions::from(&stored_topic(&[
        (OptionKey::MessageExpiry, HOUR),
        (OptionKey::LocalRetentionAge, 2 * HOUR),
        (OptionKey::MaxTopicSize, GIB),
        (OptionKey::LocalRetentionSize, 2 * GIB),
    ]));
    assert_eq!(resolved.local_retention_age, IggyExpiry::from(HOUR));
    assert_eq!(resolved.local_retention_size, MaxTopicSize::from(GIB));

    let resolved = TopicResolvedOptions::from(&stored_topic(&[
        (OptionKey::MessageExpiry, 2 * HOUR),
        (OptionKey::LocalRetentionAge, HOUR),
        (OptionKey::MaxTopicSize, 2 * GIB),
        (OptionKey::LocalRetentionSize, GIB),
    ]));
    assert_eq!(resolved.local_retention_age, IggyExpiry::from(HOUR));
    assert_eq!(resolved.local_retention_size, MaxTopicSize::from(GIB));
}

const MIB: u64 = 1 << 20;

#[test]
fn given_a_read_ahead_above_an_eighth_of_the_read_cache_when_validating_should_refuse_it() {
    let size = OptionKey::ReadCacheSize;
    let ahead = OptionKey::ReadAhead;
    assert_eq!(
        validate_read_cache(&stored_topic(&[(size, 8 * MIB), (ahead, MIB + 1)])),
        Err(IggyError::InvalidOptionValue(
            topic_option_keys::READ_AHEAD.to_string(),
        ))
    );
    for accepted in [
        stored_topic(&[(size, 8 * MIB), (ahead, MIB)]),
        // A cache of zero keeps nothing, so no readahead runs at all.
        stored_topic(&[(size, 0), (ahead, 64 * MIB)]),
        stored_topic(&[(size, 8 * MIB), (ahead, 0)]),
        // Alone, either is judged against each node's own setting.
        stored_topic(&[(ahead, 64 * MIB)]),
        stored_topic(&[(size, TOPIC_READ_CACHE_SIZE_MIN)]),
        stored_topic(&[]),
    ] {
        assert_eq!(validate_read_cache(&accepted), Ok(()));
    }
}

#[test]
fn given_read_cache_keys_when_resolving_should_keep_zero_on_every_topic_type() {
    for topic_type in ["normal", "geo"] {
        let mut stored =
            stored_topic(&[(OptionKey::ReadCacheSize, 0), (OptionKey::ReadAhead, MIB)]);
        stored.insert(
            HeaderKey::from(OptionKey::TopicType),
            OptionValue::explicit(HeaderValue::try_from(topic_type).unwrap()),
        );
        assert_eq!(
            TopicResolvedOptions::from(&stored).read_cache,
            TopicReadCache {
                size: Some(IggyByteSize::from(0u64)),
                read_ahead: Some(IggyByteSize::from(MIB)),
            },
            "{topic_type}"
        );
    }
    assert_eq!(
        TopicResolvedOptions::from(&stored_topic(&[])).read_cache,
        TopicReadCache::default(),
        "an unset key leaves each node its own setting"
    );
}

#[test]
fn given_read_cache_keys_when_updating_should_send_zero_and_keep_unset_keys_out() {
    let update = TopicUpdateOptions {
        read_cache: TopicReadCache {
            size: Some(IggyByteSize::from(0u64)),
            read_ahead: None,
        },
        ..TopicUpdateOptions::default()
    };
    let set = crate::wire_conversions::resource_options_from_wire(
        &update.to_patch().expect("the patch encodes").set,
        true,
    )
    .expect("the set block decodes");
    assert_eq!(
        set.get(&HeaderKey::from(OptionKey::ReadCacheSize)),
        Some(&OptionValue::explicit(HeaderValue::from(0u64)))
    );
    assert!(!set.contains_key(&HeaderKey::from(OptionKey::ReadAhead)));
    let body = update.to_update_body().expect("the body builds");
    assert!(body.set.contains_key(topic_option_keys::READ_CACHE_SIZE));
    let below_floor = TopicUpdateOptions {
        read_cache: TopicReadCache {
            size: None,
            read_ahead: Some(IggyByteSize::from(TOPIC_READ_AHEAD_MIN - 1)),
        },
        ..TopicUpdateOptions::default()
    };
    assert_eq!(
        below_floor.to_patch(),
        Err(IggyError::InvalidOptionValue(
            topic_option_keys::READ_AHEAD.to_string()
        ))
    );
}

#[test]
fn given_the_typed_read_cache_view_when_merging_should_take_each_set_key_over_the_defaults() {
    let sized = TopicReadCache {
        size: Some(IggyByteSize::from(MIB)),
        read_ahead: None,
    };
    let defaults = TopicReadCache {
        size: Some(IggyByteSize::from(2 * MIB)),
        read_ahead: Some(IggyByteSize::from(0u64)),
    };
    let merged = sized.or(defaults);
    assert_eq!(merged.size, Some(IggyByteSize::from(MIB)));
    assert_eq!(merged.read_ahead, Some(IggyByteSize::from(0u64)));
    let mut set = TopicReadCache::default();
    set.set(OptionKey::TombstoneGrace, IggyByteSize::from(MIB));
    assert_eq!(set, TopicReadCache::default(), "no other key lands in it");
    assert_eq!(set.get(OptionKey::MessageExpiry), None);
}

#[test]
fn given_tiered_storage_when_a_request_turns_it_on_should_admit_it_only_in_a_ready_cluster() {
    let request = |enabled: bool| -> ResourceOptions {
        [(
            HeaderKey::from(OptionKey::TieredStorage),
            OptionValue::explicit(HeaderValue::from(enabled)),
        )]
        .into()
    };

    assert_eq!(
        admit_tiered_storage(&request(true), false),
        Err(IggyError::FeatureUnavailable)
    );
    assert_eq!(admit_tiered_storage(&request(true), true), Ok(()));
    for cluster_ready in [false, true] {
        assert_eq!(admit_tiered_storage(&request(false), cluster_ready), Ok(()));
        assert_eq!(
            admit_tiered_storage(&ResourceOptions::new(), cluster_ready),
            Ok(())
        );
    }
}

#[test]
fn to_wire_parse_roundtrip_preserves_typed_fields() {
    let options = TopicCreateOptions {
        compression_algorithm: Some(CompressionAlgorithm::Gzip),
        message_expiry: Some(IggyExpiry::from(5_000_000u64)),
        max_topic_size: Some(MaxTopicSize::from(2_000_000_000u64)),
        segment_size: Some(IggyByteSize::from(134_217_728u64)),
        durability: Durability::Persisted,
        messages_required_to_save: Some(500),
        size_of_messages_required_to_save: Some(IggyByteSize::from(2_097_152u64)),
        preallocate_segments: Some(false),
        replication_factor: Some(2),
        segment_max_age: Some(IggyExpiry::from(3_600_000_000u64)),
        tiered_storage: Some(true),
        local_retention_age: Some(IggyExpiry::from(1_800_000_000u64)),
        local_retention_size: Some(MaxTopicSize::from(1_000_000_000u64)),
        topic_type: Some(TopicType::Geo),
        geo_mode: Some(GeoMode::GeoTiered),
        geo_durations: GeoTopicDurations {
            fresh_upload_interval: Some(IggyDuration::from(0u64)),
            consumer_offset_upload_interval: Some(IggyDuration::from(20_000u64)),
            positions_publish_interval: Some(IggyDuration::from(2_000_000u64)),
            tombstone_grace: Some(IggyDuration::from(3_600_000_000u64)),
            positions_resume_timeout: Some(IggyDuration::from(0u64)),
            long_term_rewrite_max_interval: Some(IggyDuration::from(30_000_000u64)),
        },
        read_cache: TopicReadCache {
            size: Some(IggyByteSize::from(0u64)),
            read_ahead: Some(IggyByteSize::from(1_048_576u64)),
        },
        partitions_count: None,
        consumer_offset_durability: Durability::Replicated,
        partition_resize_policy: Some(PartitionResizePolicy::Fixed),
        raw: BTreeMap::new(),
    };
    let parsed = TopicCreateOptions::parse(&options.to_wire().unwrap()).unwrap();
    assert_eq!(parsed, options);
}

fn explicit_options(entries: &[(OptionKey, &str)]) -> ResourceOptions {
    entries
        .iter()
        .map(|(key, value)| {
            (
                HeaderKey::from(*key),
                OptionValue::explicit(HeaderValue::try_from(*value).unwrap()),
            )
        })
        .collect()
}

#[test]
fn given_a_create_when_validating_geo_options_should_accept_what_its_type_can_have() {
    for admitted in [
        explicit_options(&[]),
        explicit_options(&[(OptionKey::TopicType, "normal")]),
        explicit_options(&[
            (OptionKey::TopicType, "normal"),
            (OptionKey::TieredStorage, "true"),
            (OptionKey::PartitionResizePolicy, "mutable"),
        ]),
        explicit_options(&[(OptionKey::TopicType, "geo")]),
        explicit_options(&[(OptionKey::TopicType, "geo"), (OptionKey::GeoMode, "geo")]),
        explicit_options(&[
            (OptionKey::TopicType, "geo"),
            (OptionKey::GeoMode, "geo_tiered"),
        ]),
        explicit_options(&[
            (OptionKey::TopicType, "geo"),
            (OptionKey::TieredStorage, "false"),
            (OptionKey::PartitionResizePolicy, "grow_only"),
        ]),
        explicit_options(&[
            (OptionKey::TopicType, "normal"),
            (OptionKey::PartitionResizePolicy, "fixed"),
        ]),
        explicit_options(&[(OptionKey::PartitionResizePolicy, "mutable")]),
        explicit_options(&[
            (OptionKey::TopicType, "geo"),
            (OptionKey::GeoMode, "geo_link"),
        ]),
        explicit_options(&[
            (OptionKey::TopicType, "geo"),
            (OptionKey::GeoMode, "geo_link"),
            (OptionKey::TieredStorage, "true"),
            (OptionKey::PartitionResizePolicy, "grow_only"),
        ]),
    ] {
        assert_eq!(validate_geo_topic(&admitted), Ok(()));
    }
}

#[test]
fn given_a_create_when_validating_geo_options_should_refuse_what_its_type_cannot_have() {
    let refusals = [
        (
            explicit_options(&[(OptionKey::GeoMode, "geo")]),
            topic_option_keys::GEO_MODE,
        ),
        (
            explicit_options(&[
                (OptionKey::TopicType, "normal"),
                (OptionKey::GeoMode, "geo_tiered"),
            ]),
            topic_option_keys::GEO_MODE,
        ),
        (
            explicit_options(&[(OptionKey::PartitionResizePolicy, "grow_only")]),
            topic_option_keys::PARTITION_RESIZE_POLICY,
        ),
        (
            explicit_options(&[
                (OptionKey::TopicType, "normal"),
                (OptionKey::PartitionResizePolicy, "grow_only"),
            ]),
            topic_option_keys::PARTITION_RESIZE_POLICY,
        ),
        (
            explicit_options(&[
                (OptionKey::TopicType, "geo"),
                (OptionKey::TieredStorage, "true"),
            ]),
            topic_option_keys::TIERED_STORAGE,
        ),
        (
            explicit_options(&[
                (OptionKey::TopicType, "geo"),
                (OptionKey::GeoMode, "geo_tiered"),
                (OptionKey::TieredStorage, "true"),
            ]),
            topic_option_keys::TIERED_STORAGE,
        ),
        (
            explicit_options(&[
                (OptionKey::TopicType, "geo"),
                (OptionKey::GeoMode, "geo_link"),
                (OptionKey::TieredStorage, "false"),
            ]),
            topic_option_keys::TIERED_STORAGE,
        ),
        (
            explicit_options(&[(OptionKey::GeoMode, "geo_link")]),
            topic_option_keys::GEO_MODE,
        ),
        (
            explicit_options(&[
                (OptionKey::TopicType, "geo"),
                (OptionKey::PartitionResizePolicy, "mutable"),
            ]),
            topic_option_keys::PARTITION_RESIZE_POLICY,
        ),
        (
            explicit_options(&[
                (OptionKey::TopicType, "geo"),
                (OptionKey::PartitionResizePolicy, "fixed"),
            ]),
            topic_option_keys::PARTITION_RESIZE_POLICY,
        ),
        (
            explicit_options(&[
                (OptionKey::TopicType, "geo"),
                (OptionKey::GeoMode, "geo_link"),
                (OptionKey::PartitionResizePolicy, "mutable"),
            ]),
            topic_option_keys::PARTITION_RESIZE_POLICY,
        ),
        (
            explicit_options(&[
                (OptionKey::TopicType, "geo"),
                (OptionKey::GeoMode, "geo_link"),
                (OptionKey::PartitionResizePolicy, "fixed"),
            ]),
            topic_option_keys::PARTITION_RESIZE_POLICY,
        ),
    ];
    for (refused, key) in refusals {
        assert_eq!(
            validate_geo_topic(&refused),
            Err(IggyError::InvalidOptionValue(key.to_owned()))
        );
    }
}

const fn cluster(cluster_ready: bool, has_origin: bool) -> GeoTopicAdmission {
    GeoTopicAdmission {
        cluster_ready,
        has_origin,
    }
}

#[test]
fn given_a_create_when_admitting_a_geo_topic_should_need_a_ready_cluster_and_the_geo_mode() {
    for normal in [
        explicit_options(&[]),
        explicit_options(&[(OptionKey::TopicType, "normal")]),
    ] {
        for cluster_ready in [false, true] {
            for has_origin in [false, true] {
                assert_eq!(
                    admit_geo_topic(&normal, cluster(cluster_ready, has_origin)),
                    Ok(())
                );
            }
        }
    }
    for geo in [
        explicit_options(&[(OptionKey::TopicType, "geo")]),
        explicit_options(&[(OptionKey::TopicType, "geo"), (OptionKey::GeoMode, "geo")]),
    ] {
        for has_origin in [false, true] {
            assert_eq!(admit_geo_topic(&geo, cluster(true, has_origin)), Ok(()));
            assert_eq!(
                admit_geo_topic(&geo, cluster(false, has_origin)),
                Err(IggyError::FeatureUnavailable)
            );
        }
    }
    let geo_tiered = explicit_options(&[
        (OptionKey::TopicType, "geo"),
        (OptionKey::GeoMode, "geo_tiered"),
    ]);
    for has_origin in [false, true] {
        assert_eq!(
            admit_geo_topic(&geo_tiered, cluster(true, has_origin)),
            Ok(())
        );
        assert_eq!(
            admit_geo_topic(&geo_tiered, cluster(false, has_origin)),
            Err(IggyError::FeatureUnavailable)
        );
    }
}

fn geo_topic_stored(mode: &str, durability: &str, offsets: &str) -> ResourceOptions {
    explicit_options(&[
        (OptionKey::TopicType, "geo"),
        (OptionKey::GeoMode, mode),
        (OptionKey::Durability, durability),
        (OptionKey::ConsumerOffsetDurability, offsets),
    ])
}

fn with_mode(stored: &ResourceOptions, mode: &str) -> ResourceOptions {
    let mut patched = stored.clone();
    patched.insert(
        HeaderKey::from(OptionKey::GeoMode),
        OptionValue::explicit(HeaderValue::try_from(mode).unwrap()),
    );
    patched
}

#[test]
fn given_a_geo_topic_when_switching_its_mode_should_allow_only_geo_and_geo_tiered() {
    let refused = |key: &str| Err(IggyError::InvalidOptionValue(key.to_owned()));
    for (from, to, verdict) in [
        ("geo", "geo", Ok(())),
        ("geo", "geo_tiered", Ok(())),
        ("geo_tiered", "geo", Ok(())),
        ("geo_tiered", "geo_tiered", Ok(())),
        ("geo_link", "geo_link", Ok(())),
        ("geo", "geo_link", refused("geo_mode")),
        ("geo_tiered", "geo_link", refused("geo_mode")),
        ("geo_link", "geo", refused("geo_mode")),
        ("geo_link", "geo_tiered", refused("geo_mode")),
    ] {
        let stored = geo_topic_stored(from, "persisted", "persisted");
        assert_eq!(
            validate_geo_mode_switch(&stored, &with_mode(&stored, to)),
            verdict,
            "{from} -> {to}"
        );
    }
}

/// Every geo mode runs `persisted`, so a switch has no durability to check,
/// and a topic stored with `replicated` before its mode fixed the durability
/// switches too, and comes out `persisted`.
#[test]
fn given_a_geo_topic_when_switching_between_geo_and_geo_tiered_should_keep_it_persisted() {
    for (from, to) in [("geo", "geo_tiered"), ("geo_tiered", "geo")] {
        for stored_durability in ["persisted", "replicated"] {
            let stored = geo_topic_stored(from, stored_durability, stored_durability);
            let mut patched = with_mode(&stored, to);
            assert_eq!(
                validate_geo_mode_switch(&stored, &patched),
                Ok(()),
                "{from} ({stored_durability}) -> {to}"
            );
            let resolved = fix_options_by_mode(&mut patched, None);
            assert_eq!(resolved.geo_mode, Some(to.parse().unwrap()));
            assert_eq!(resolved.runtime.durability, Durability::Persisted);
            assert_eq!(
                resolved.runtime.consumer_offset_durability,
                Durability::Persisted
            );
        }
    }
}

#[test]
fn given_a_normal_topic_when_an_update_names_a_geo_mode_should_refuse_it() {
    let stored = explicit_options(&[(OptionKey::TopicType, "normal")]);
    assert_eq!(
        validate_geo_mode_switch(&stored, &with_mode(&stored, "geo_tiered")),
        Err(IggyError::InvalidOptionValue("geo_mode".to_owned()))
    );
    assert_eq!(validate_geo_mode_switch(&stored, &stored), Ok(()));
}

#[test]
fn given_a_create_when_admitting_a_geo_link_topic_should_need_an_origin_and_a_ready_cluster() {
    let geo_link = explicit_options(&[
        (OptionKey::TopicType, "geo"),
        (OptionKey::GeoMode, "geo_link"),
    ]);
    assert_eq!(admit_geo_topic(&geo_link, cluster(true, true)), Ok(()));
    assert_eq!(admit_geo_link_origin(&geo_link, true), Ok(()));
    assert_eq!(
        admit_geo_link_origin(&geo_link, false),
        Err(IggyError::InvalidConfiguration)
    );
    for other in [
        explicit_options(&[]),
        explicit_options(&[(OptionKey::TopicType, "geo")]),
        explicit_options(&[
            (OptionKey::TopicType, "geo"),
            (OptionKey::GeoMode, "geo_tiered"),
        ]),
    ] {
        assert_eq!(admit_geo_link_origin(&other, false), Ok(()));
    }
    assert_eq!(
        admit_geo_topic(&geo_link, cluster(false, true)),
        Err(IggyError::FeatureUnavailable)
    );
    // A missing origin never mends itself, so it is named before the
    // store that a retry can find ready.
    for cluster_ready in [false, true] {
        assert_eq!(
            admit_geo_topic(&geo_link, cluster(cluster_ready, false)),
            Err(IggyError::InvalidConfiguration)
        );
    }
}

#[test]
fn given_stored_type_and_mode_when_resolving_should_give_a_mode_only_to_a_geo_topic() {
    let stored = |entries: &[(OptionKey, &str)]| -> TopicResolvedOptions {
        let options: ResourceOptions = entries
            .iter()
            .map(|(key, value)| {
                (
                    HeaderKey::from(*key),
                    OptionValue::derived(HeaderValue::try_from(*value).unwrap()),
                )
            })
            .collect();
        TopicResolvedOptions::from(&options)
    };

    let legacy = stored(&[]);
    assert_eq!(legacy.topic_type, TopicType::Normal);
    assert_eq!(legacy.geo_mode, None);
    let normal = stored(&[
        (OptionKey::TopicType, "normal"),
        (OptionKey::GeoMode, "geo"),
    ]);
    assert_eq!(normal.topic_type, TopicType::Normal);
    assert_eq!(normal.geo_mode, None);
    let geo = stored(&[(OptionKey::TopicType, "geo")]);
    assert_eq!(geo.topic_type, TopicType::Geo);
    assert_eq!(geo.geo_mode, Some(GeoMode::Geo));
    let geo_tiered = stored(&[
        (OptionKey::TopicType, "geo"),
        (OptionKey::GeoMode, "geo_tiered"),
    ]);
    assert_eq!(geo_tiered.geo_mode, Some(GeoMode::GeoTiered));
}

#[test]
fn given_stored_type_and_mode_when_resolving_should_grow_only_partitions_and_place_batches_of_a_geo_topic()
 {
    let stored = |entries: &[(OptionKey, &str)]| -> TopicResolvedOptions {
        TopicResolvedOptions::from(&explicit_options(entries))
    };

    let normal = stored(&[(OptionKey::PartitionResizePolicy, "mutable")]);
    assert_eq!(
        normal.partition_resize_policy,
        PartitionResizePolicy::Mutable
    );
    assert!(!normal.runtime.places_batches);
    assert!(!normal.runtime.long_term_log);
    let geo = stored(&[
        (OptionKey::TopicType, "geo"),
        (OptionKey::PartitionResizePolicy, "mutable"),
    ]);
    assert_eq!(geo.partition_resize_policy, PartitionResizePolicy::GrowOnly);
    assert!(geo.runtime.places_batches);
    assert!(geo.runtime.long_term_log);
    assert!(!geo.runtime.tiered_storage);
    let geo_tiered = stored(&[
        (OptionKey::TopicType, "geo"),
        (OptionKey::GeoMode, "geo_tiered"),
    ]);
    assert_eq!(
        geo_tiered.partition_resize_policy,
        PartitionResizePolicy::GrowOnly
    );
    assert!(!geo_tiered.runtime.places_batches);
    assert!(geo_tiered.runtime.long_term_log);
}

#[test]
fn given_a_stored_geo_link_topic_when_resolving_should_keep_a_tiered_local_log() {
    let stored = |entries: &[(OptionKey, &str)]| -> TopicResolvedOptions {
        TopicResolvedOptions::from(&explicit_options(entries))
    };

    for geo_link in [
        stored(&[
            (OptionKey::TopicType, "geo"),
            (OptionKey::GeoMode, "geo_link"),
        ]),
        // A stored value against the mode is ignored, not trusted.
        stored(&[
            (OptionKey::TopicType, "geo"),
            (OptionKey::GeoMode, "geo_link"),
            (OptionKey::TieredStorage, "false"),
        ]),
    ] {
        assert_eq!(geo_link.geo_mode, Some(GeoMode::GeoLink));
        assert_eq!(
            geo_link.partition_resize_policy,
            PartitionResizePolicy::GrowOnly
        );
        assert!(geo_link.tiered_storage);
        let runtime = geo_link.runtime;
        assert!(runtime.tiered_storage);
        assert!(runtime.geo_topic);
        assert!(runtime.geo_link_origin);
        assert!(!runtime.geo_link_shadow);
        assert!(!runtime.places_batches);
        assert!(!runtime.long_term_log);
        assert!(!runtime.awaits_topic_object());
    }

    let geo = stored(&[(OptionKey::TopicType, "geo")]).runtime;
    assert!(geo.geo_topic && geo.awaits_topic_object());
    assert!(!geo.geo_link_origin && !geo.geo_link_shadow && !geo.tiered_storage);
    let geo_tiered = stored(&[
        (OptionKey::TopicType, "geo"),
        (OptionKey::GeoMode, "geo_tiered"),
    ])
    .runtime;
    assert!(geo_tiered.geo_topic && geo_tiered.awaits_topic_object());
    assert!(!geo_tiered.geo_link_origin && !geo_tiered.tiered_storage);
    // A mode on a normal topic is ignored, so it links nothing.
    let normal = stored(&[(OptionKey::GeoMode, "geo_link")]).runtime;
    assert!(!normal.geo_topic && !normal.geo_link_origin && !normal.tiered_storage);
    assert!(!normal.awaits_topic_object());
}

#[test]
fn given_a_geo_link_create_when_deriving_defaults_should_store_what_the_mode_fixes() {
    let mut explicit = explicit_options(&[
        (OptionKey::TopicType, "geo"),
        (OptionKey::GeoMode, "geo_link"),
        (OptionKey::Durability, "replicated"),
        (OptionKey::ConsumerOffsetDurability, "replicated"),
    ]);
    assert!(crate::drop_options_fixed_by_type(&mut explicit));
    let derived = derived_defaults(OptionsScope::Topic, &explicit).unwrap();
    let tiered = &derived[&HeaderKey::from(OptionKey::TieredStorage)];
    assert!(!tiered.explicit);
    let mut stored = derived;
    stored.extend(explicit);
    let resolved = TopicResolvedOptions::from(&stored);
    assert!(resolved.tiered_storage);
    assert_eq!(resolved.runtime.durability, Durability::Persisted);
    assert_eq!(
        resolved.runtime.consumer_offset_durability,
        Durability::Persisted
    );
    assert_eq!(
        resolved.partition_resize_policy,
        PartitionResizePolicy::GrowOnly
    );
    assert_eq!(
        TopicCreateOptions::from_resource_options(&stored).tiered_storage,
        Some(true)
    );
}

#[test]
fn given_omitted_resize_policy_when_resolving_defaults_should_persist_mutable_as_derived() {
    let options = TopicCreateOptions::default();
    let supplied = options.to_wire().unwrap();
    let stored = derived_defaults(
        OptionsScope::Topic,
        &crate::wire_conversions::resource_options_from_wire(&supplied, true).unwrap(),
    )
    .unwrap();
    let policy = &stored[&HeaderKey::from_str(topic_option_keys::PARTITION_RESIZE_POLICY).unwrap()];
    assert_eq!(policy.value.as_bytes(), b"mutable");
    assert!(!policy.explicit);
    assert_eq!(
        TopicCreateOptions::from_resource_options(&stored).partition_resize_policy,
        Some(PartitionResizePolicy::Mutable),
    );
    assert!(
        !supplied
            .into_iter()
            .any(|entry| entry.key == topic_option_keys::PARTITION_RESIZE_POLICY.as_bytes())
    );
}

#[test]
fn given_raw_resize_policy_when_encoding_should_match_binary_and_http_values() {
    let mut options = TopicCreateOptions {
        raw: BTreeMap::from([(
            topic_option_keys::PARTITION_RESIZE_POLICY.to_owned(),
            "fixed".to_owned(),
        )]),
        ..TopicCreateOptions::default()
    };
    assert_eq!(
        TopicCreateOptions::parse(&options.to_wire().unwrap())
            .unwrap()
            .partition_resize_policy,
        Some(PartitionResizePolicy::Fixed),
    );
    assert_eq!(
        options.to_input_map().unwrap()[topic_option_keys::PARTITION_RESIZE_POLICY],
        OptionInputValue::String("fixed".to_owned().into())
    );

    options.partition_resize_policy = Some(PartitionResizePolicy::Mutable);
    assert_eq!(
        TopicCreateOptions::parse(&options.to_wire().unwrap())
            .unwrap()
            .partition_resize_policy,
        Some(PartitionResizePolicy::Mutable),
    );
    assert_eq!(
        options.to_input_map().unwrap()[topic_option_keys::PARTITION_RESIZE_POLICY],
        OptionInputValue::String("mutable".to_owned().into())
    );
}

#[test]
fn given_invalid_resize_policy_when_parsing_should_reject_value_and_kind() {
    for value in [
        HeaderValue::from_str("unknown").unwrap(),
        HeaderValue::from(1_u32),
        HeaderValue::from(true),
    ] {
        let options = ResourceOptions::from([(
            HeaderKey::from_str(topic_option_keys::PARTITION_RESIZE_POLICY).unwrap(),
            OptionValue::explicit(value),
        )]);
        let wire =
            crate::wire_conversions::resource_options_to_wire(&options, OptionsProvenance::All)
                .unwrap();
        assert_eq!(
            TopicCreateOptions::parse(&wire),
            Err(IggyError::InvalidOptionValue(
                topic_option_keys::PARTITION_RESIZE_POLICY.to_owned()
            )),
        );
    }
}

#[test]
fn partitions_count_never_enters_the_options_block() {
    // It is a fixed field of the CreateTopic command, so encoding it as a
    // TLV entry would both duplicate it and make it look like a stored
    // topic setting.
    let options = TopicCreateOptions {
        partitions_count: Some(7),
        ..TopicCreateOptions::default()
    };
    assert_eq!(options.to_wire().unwrap().into_iter().count(), 2);
    // ...and the key is rejected if a client hand-rolls it into the block.
    let raw = TopicCreateOptions {
        raw: BTreeMap::from([("partitions_count".to_string(), "7".to_string())]),
        ..TopicCreateOptions::default()
    };
    assert_eq!(
        TopicCreateOptions::parse(&raw.to_wire().unwrap()),
        Err(IggyError::UnsupportedOptionKey(
            "partitions_count".to_string()
        ))
    );
}

#[test]
fn resource_options_render_as_readable_json_and_round_trip() {
    // `HeaderKey` serializes as a struct, and JSON object keys must be
    // strings, so the derived impl fails with "key must be a string" for
    // any non-empty map. Keys render as their plain text, values as
    // readable text plus their kind, so an HTTP reader rebuilds the exact
    // value a binary reader gets.
    #[derive(Debug, serde::Serialize, serde::Deserialize, PartialEq)]
    struct Holder {
        #[serde(default, with = "super::resource_options_json")]
        options: ResourceOptions,
    }

    let holder = Holder {
        options: ResourceOptions::from([(
            HeaderKey::from_str(topic_option_keys::SEGMENT_SIZE).unwrap(),
            OptionValue::derived(HeaderValue::from(1024u64 * 1024)),
        )]),
    };
    let json = serde_json::to_string(&holder).expect("options must serialize as JSON");
    assert!(
        json.contains("\"segment_size\""),
        "the key must render as plain text, got: {json}"
    );
    assert!(
        json.contains("\"value\":\"1048576\"") && json.contains("\"kind\":\"uint64\""),
        "the value must render as text with its kind, got: {json}"
    );

    let decoded: Holder = serde_json::from_str(&json).expect("options must round-trip");
    assert_eq!(
        decoded, holder,
        "kind and provenance survive the round trip"
    );
}

#[test]
fn given_all_header_kinds_when_roundtripping_http_should_preserve_bytes_and_provenance() {
    #[derive(Debug, serde::Serialize, serde::Deserialize, PartialEq)]
    struct Holder {
        #[serde(default, with = "super::resource_options_json")]
        options: ResourceOptions,
    }
    let values = [
        HeaderValue::try_from([0u8, 255, 7].as_slice()).unwrap(),
        HeaderValue::try_from("text with spaces").unwrap(),
        HeaderValue::from(true),
        HeaderValue::from(-5i8),
        HeaderValue::from(-300i16),
        HeaderValue::from(-70_000i32),
        HeaderValue::from(i64::MIN),
        HeaderValue::from(i128::MAX),
        HeaderValue::from(250u8),
        HeaderValue::from(65_000u16),
        HeaderValue::from(u32::MAX),
        HeaderValue::from(u64::MAX - 1),
        HeaderValue::from(u128::MAX),
        HeaderValue::from(f32::from_bits(0x7fc0_0001)),
        HeaderValue::from(-0.0f64),
        HeaderValue::from(f64::from_bits(0x7ff8_0000_0000_0abc)),
    ];
    let options: ResourceOptions = values
        .iter()
        .enumerate()
        .map(|(index, value)| {
            (
                HeaderKey::try_from(format!("future_key_{index:02}").as_str()).unwrap(),
                OptionValue {
                    value: value.clone(),
                    explicit: index % 2 == 0,
                },
            )
        })
        .collect();
    let holder = Holder { options };
    let json = serde_json::to_string(&holder).expect("serializes");
    let decoded: Holder = serde_json::from_str(&json).expect("deserializes");
    assert_eq!(decoded, holder, "{json}");
    for (kind, text) in [
        (HeaderKind::Uint64, "+5"),
        (HeaderKind::Uint64, "05"),
        (HeaderKind::Bool, "True"),
        (HeaderKind::Raw, "AAF="),
        (HeaderKind::Float32, "0x7fc00001a"),
        (HeaderKind::Raw, "not base64"),
    ] {
        assert!(
            resource_options_json::decode_value(kind, text).is_err(),
            "{kind:?} {text} must be refused"
        );
    }
}

#[test]
fn zero_valued_sentinels_normalize_to_unspecified() {
    // 0 is the ServerDefault sentinel for both expiry and size on the
    // wire, so a client sending it means "resolve from the default"
    // rather than "expire immediately" / "no space". This used to be a
    // boot-time config rejection; with the keys per-topic it is a
    // normalization at parse.
    let options = TopicCreateOptions {
        message_expiry: Some(IggyExpiry::from(0u64)),
        max_topic_size: Some(MaxTopicSize::from(0u64)),
        segment_size: Some(IggyByteSize::from(0u64)),
        ..TopicCreateOptions::default()
    };
    let parsed = TopicCreateOptions::parse(&options.to_wire().unwrap()).unwrap();
    assert_eq!(parsed.message_expiry, None);
    assert_eq!(parsed.max_topic_size, None);
    assert_eq!(parsed.segment_size, None);
}

#[test]
fn sentinel_zeros_do_not_survive_re_encoding() {
    // A client may send 0 to mean "resolve the default". Parsing normalizes
    // it to absent, so admission puts the resolved value in the derived
    // block -- but apply merges with explicit winning. If the literal 0
    // were still in the explicit block it would land back on top as the
    // stored effective value, and a restart would re-parse it to absent and
    // fall back to the node default rather than the value resolved at
    // creation. Re-encoding from the parse is what drops it.
    let sent = TopicCreateOptions {
        message_expiry: Some(IggyExpiry::from(0u64)),
        max_topic_size: Some(MaxTopicSize::from(0u64)),
        segment_size: Some(IggyByteSize::from(0u64)),
        size_of_messages_required_to_save: Some(IggyByteSize::from(0u64)),
        durability: Durability::Persisted,
        ..TopicCreateOptions::default()
    };
    let parsed = TopicCreateOptions::parse(&sent.to_wire().unwrap()).unwrap();
    let re_encoded = parsed.to_wire().unwrap();
    let stored = crate::wire_conversions::resource_options_from_wire(&re_encoded, true).unwrap();

    for key in [
        topic_option_keys::MESSAGE_EXPIRY,
        topic_option_keys::MAX_TOPIC_SIZE,
        topic_option_keys::SEGMENT_SIZE,
        topic_option_keys::SIZE_OF_MESSAGES_REQUIRED_TO_SAVE,
    ] {
        assert!(
            !stored.contains_key(&HeaderKey::from_str(key).unwrap()),
            "{key} sentinel must not be persisted as an explicit value"
        );
    }
    // A non-sentinel key alongside them still rides through untouched.
    assert!(stored.contains_key(&HeaderKey::from_str(topic_option_keys::DURABILITY).unwrap()));
}

#[test]
fn runtime_options_derive_from_the_persisted_map() {
    let options = TopicCreateOptions {
        segment_size: Some(IggyByteSize::from(2_097_152u64)),
        durability: Durability::Persisted,
        messages_required_to_save: Some(9),
        ..TopicCreateOptions::default()
    };
    // What admission persists: the client block merged with derived
    // defaults, keyed by HeaderKey. The channel reads exactly this.
    let persisted =
        crate::wire_conversions::resource_options_from_wire(&options.to_wire().unwrap(), true)
            .unwrap();
    let runtime = TopicRuntimeOptions::from_resource_options(&persisted);
    assert_eq!(runtime.segment_size, Some(IggyByteSize::from(2_097_152u64)));
    assert_eq!(runtime.durability, Durability::Persisted);
    assert_eq!(runtime.messages_required_to_save, Some(9));
    assert_eq!(runtime.size_of_messages_required_to_save, None);
}

#[test]
fn raw_durability_can_strengthen_the_replicated_default() {
    let options = TopicCreateOptions {
        raw: BTreeMap::from([("durability".to_owned(), "persisted".to_owned())]),
        ..TopicCreateOptions::default()
    };
    let parsed = TopicCreateOptions::parse(&options.to_wire().unwrap()).unwrap();
    assert_eq!(parsed.durability, Durability::Persisted);
    assert_eq!(parsed.consumer_offset_durability, Durability::Replicated);
    assert_eq!(
        options.to_input_map().unwrap()["durability"],
        OptionInputValue::String("persisted".to_owned().into())
    );
}

#[test]
fn conflicting_durability_is_rejected_by_both_encoders() {
    let options = TopicCreateOptions {
        durability: Durability::Persisted,
        raw: BTreeMap::from([("durability".to_string(), "replicated".to_string())]),
        ..TopicCreateOptions::default()
    };
    assert!(options.to_wire().is_err());
    assert!(options.to_input_map().is_err());
}

#[test]
fn omitted_durability_is_independent_and_remains_derived() {
    for (key, other) in [
        (
            topic_option_keys::DURABILITY,
            topic_option_keys::CONSUMER_OFFSET_DURABILITY,
        ),
        (
            topic_option_keys::CONSUMER_OFFSET_DURABILITY,
            topic_option_keys::DURABILITY,
        ),
    ] {
        let supplied = crate::wire_conversions::resource_options_to_wire(
            &ResourceOptions::from([(
                HeaderKey::from_str(key).unwrap(),
                OptionValue::explicit(HeaderValue::from_str("persisted").unwrap()),
            )]),
            OptionsProvenance::All,
        )
        .unwrap();
        let parsed = TopicCreateOptions::parse(&supplied).unwrap();
        let explicit = parsed
            .to_explicit_wire(|key| {
                supplied
                    .into_iter()
                    .any(|entry| entry.key == key.as_bytes())
            })
            .unwrap();
        assert_eq!(explicit.into_iter().count(), 1);
        let derived = derived_defaults(
            OptionsScope::Topic,
            &crate::wire_conversions::resource_options_from_wire(&explicit, true).unwrap(),
        )
        .unwrap();
        assert!(!derived.contains_key(&HeaderKey::from_str(key).unwrap()));
        assert_eq!(
            derived[&HeaderKey::from_str(other).unwrap()]
                .value
                .as_bytes(),
            b"replicated"
        );
    }
}

#[test]
fn both_durability_defaults_are_emitted_and_legacy_key_is_refused() {
    let options = TopicCreateOptions::default().to_option_map().unwrap();
    for key in [
        topic_option_keys::DURABILITY,
        topic_option_keys::CONSUMER_OFFSET_DURABILITY,
    ] {
        let value = &options[&HeaderKey::from_str(key).unwrap()];
        assert_eq!(value.value.kind(), HeaderKind::String);
        assert_eq!(value.value.as_bytes(), b"replicated");
        assert!(value.explicit);
    }
    let legacy = TopicCreateOptions {
        raw: BTreeMap::from([("enforce_fsync".to_string(), "true".to_string())]),
        ..TopicCreateOptions::default()
    };
    assert!(matches!(
        TopicCreateOptions::parse(&legacy.to_wire().unwrap()),
        Err(IggyError::UnsupportedOptionKey(_))
    ));
}

#[test]
fn raw_entries_ride_as_strings_and_unknown_keys_reject() {
    // `prepare_queue_depth` stays server-side on purpose: it is a
    // node-resource bound (the view-change wire caps it), so a
    // client-chosen value is an amplifier rather than a topic property.
    let options = TopicCreateOptions {
        raw: BTreeMap::from([("prepare_queue_depth".to_string(), "64".to_string())]),
        ..TopicCreateOptions::default()
    };
    assert_eq!(
        TopicCreateOptions::parse(&options.to_wire().unwrap()),
        Err(IggyError::UnsupportedOptionKey(
            "prepare_queue_depth".to_string()
        ))
    );

    // Raw entries for catalog keys parse via the config-file rules.
    let options = TopicCreateOptions {
        raw: BTreeMap::from([
            ("segment_size".to_string(), "128MiB".to_string()),
            ("durability".to_string(), "replicated".to_string()),
            (
                "size_of_messages_required_to_save".to_string(),
                "4KiB".to_string(),
            ),
        ]),
        ..TopicCreateOptions::default()
    };
    let parsed = TopicCreateOptions::parse(&options.to_wire().unwrap()).unwrap();
    assert_eq!(
        parsed.segment_size,
        Some(IggyByteSize::from(134_217_728u64))
    );
    assert_eq!(parsed.durability, Durability::Replicated);
    assert_eq!(
        parsed.size_of_messages_required_to_save,
        Some(IggyByteSize::from(4096u64))
    );
}

#[test]
fn string_values_parse_via_config_rules() {
    let options = TopicCreateOptions {
        raw: BTreeMap::from([
            ("message_expiry".to_string(), "5s".to_string()),
            ("max_topic_size".to_string(), "2GB".to_string()),
            ("compression_algorithm".to_string(), "gzip".to_string()),
        ]),
        ..TopicCreateOptions::default()
    };
    let parsed = TopicCreateOptions::parse(&options.to_wire().unwrap()).unwrap();
    assert_eq!(parsed.message_expiry, Some(IggyExpiry::from(5_000_000u64)));
    assert_eq!(
        parsed.compression_algorithm,
        Some(CompressionAlgorithm::Gzip)
    );
    assert!(parsed.max_topic_size.is_some());
}

#[test]
fn options_block_budget_matches_user_headers() {
    // `MAX_OPTIONS_BYTES` duplicates `MAX_USER_HEADERS_SIZE` because
    // `iggy_binary_protocol` cannot import this crate. This is the only
    // place both are visible, so it is where they get tied together.
    assert_eq!(
        iggy_binary_protocol::MAX_OPTIONS_BYTES,
        crate::MAX_USER_HEADERS_SIZE as usize,
        "options inherit the user-headers byte budget; update both"
    );
}

#[test]
fn max_options_is_reachable_within_the_byte_budget() {
    // The cheapest entry is 12 bytes: kind + u32 length + one byte, for
    // key and value each. If the budget ever drops below this product the
    // entry cap becomes unreachable and `MAX_OPTIONS` stops being the
    // limit that actually binds.
    const MIN_ENTRY_BYTES: usize = 2 * (1 + 4 + 1);
    assert!(
        iggy_binary_protocol::MAX_OPTIONS as usize * MIN_ENTRY_BYTES
            <= iggy_binary_protocol::MAX_OPTIONS_BYTES,
        "MAX_OPTIONS entries must fit in MAX_OPTIONS_BYTES"
    );
}

#[test]
fn flush_threshold_ceilings_are_derived_from_the_segment_maximum() {
    // A threshold no segment can reach never trips, so committed messages
    // sit in the journal - which a crash does not preserve - until the
    // segment rotates. The message ceiling follows from the byte one: a
    // message costs at least its header on disk.
    assert_eq!(
        u64::from(MAX_MESSAGES_REQUIRED_TO_SAVE),
        MAX_SIZE_OF_MESSAGES_REQUIRED_TO_SAVE
            / crate::IGGY_MESSAGE_HEADER_SIZE
                .try_into()
                .unwrap_or(u64::MAX),
        "message ceiling must stay derived from the byte ceiling"
    );
}

#[test]
fn parse_rejects_flush_thresholds_above_their_ceilings() {
    let over_messages = TopicCreateOptions {
        raw: BTreeMap::from([(
            topic_option_keys::MESSAGES_REQUIRED_TO_SAVE.to_string(),
            (u64::from(MAX_MESSAGES_REQUIRED_TO_SAVE) + 1).to_string(),
        )]),
        ..TopicCreateOptions::default()
    };
    assert!(
        TopicCreateOptions::parse(&over_messages.to_wire().unwrap()).is_err(),
        "a message threshold above the ceiling must be refused"
    );

    let over_bytes = TopicCreateOptions {
        raw: BTreeMap::from([(
            topic_option_keys::SIZE_OF_MESSAGES_REQUIRED_TO_SAVE.to_string(),
            (MAX_SIZE_OF_MESSAGES_REQUIRED_TO_SAVE + 1).to_string(),
        )]),
        ..TopicCreateOptions::default()
    };
    assert!(
        TopicCreateOptions::parse(&over_bytes.to_wire().unwrap()).is_err(),
        "a byte threshold above the ceiling must be refused"
    );

    let at_ceiling = TopicCreateOptions {
        messages_required_to_save: Some(MAX_MESSAGES_REQUIRED_TO_SAVE),
        size_of_messages_required_to_save: Some(IggyByteSize::from(
            MAX_SIZE_OF_MESSAGES_REQUIRED_TO_SAVE,
        )),
        ..TopicCreateOptions::default()
    };
    assert!(
        TopicCreateOptions::parse(&at_ceiling.to_wire().unwrap()).is_ok(),
        "the ceiling itself must remain settable"
    );
}

#[test]
fn preallocation_cap_bounds_segment_size_times_partitions() {
    assert!(validate_preallocated_topic_bytes(DEFAULT_SEGMENT_SIZE, 64).is_ok());
    assert!(validate_preallocated_topic_bytes(DEFAULT_SEGMENT_SIZE, 65).is_err());
    // The product saturates rather than wrapping into a passing value.
    assert!(validate_preallocated_topic_bytes(u64::MAX, u32::MAX).is_err());
}
