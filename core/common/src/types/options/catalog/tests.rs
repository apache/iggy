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
    reason = "test code discards the results that it does not assert on and reuses names for each step"
)]

use super::super::{OptionsProvenance, TopicReadCache, topic_option_keys};
use super::*;
use crate::wire_conversions::resource_options_to_wire;
use std::str::FromStr;
use strum::IntoEnumIterator;

#[test]
fn given_catalog_when_listing_keys_should_never_name_the_reset_field() {
    assert!(
        OptionKey::iter().all(|key| key.to_string() != crate::RESET_FIELD),
        "an option named `reset` would collide with the HTTP update body"
    );
}

#[test]
fn given_secret_catalog_key_when_describing_should_be_create_only() {
    // No update path wraps a secret, so an updatable one would be stored in
    // the clear.
    for descriptor in CATALOG
        .iter()
        .filter(|descriptor| descriptor.visibility == OptionVisibility::Secret)
    {
        assert_eq!(
            descriptor.mutability,
            OptionMutability::CreateOnly,
            "{} is a secret",
            descriptor.key
        );
    }
}

#[test]
fn given_catalog_when_iterating_should_have_unique_scoped_descriptors() {
    assert_eq!(CATALOG.len(), OptionKey::iter().count());
    for (index, key) in OptionKey::iter().enumerate() {
        let descriptor = key.descriptor();
        assert_eq!(descriptor.key, key, "catalog row {index} out of order");
        assert!(!descriptor.scopes.is_empty(), "{key} has no scope");
        assert!(
            !(descriptor.description)().is_empty(),
            "{key} has no description"
        );
        if let Some(default) = descriptor.default_value().expect("default encodes") {
            assert_eq!(default.kind(), descriptor.kind, "{key} default kind");
        }
        match descriptor.visibility {
            OptionVisibility::ReadOnly => {
                assert_eq!(descriptor.storage, OptionStorage::Computed, "{key}");
            }
            OptionVisibility::Public | OptionVisibility::Secret | OptionVisibility::Internal => {
                assert_ne!(descriptor.storage, OptionStorage::Computed, "{key}");
            }
        }
        let header = HeaderKey::from(key);
        assert_eq!(OptionKey::try_from(&header), Ok(key));
        assert_eq!(OptionKey::from_str(&key.to_string()), Ok(key));
    }
    assert_topic_option_keys_name_their_catalog_keys();
    let resettable: Vec<OptionKey> = OptionKey::iter()
        .filter(|key| key.descriptor().is_resettable())
        .collect();
    assert_eq!(
        resettable,
        [
            OptionKey::MessageExpiry,
            OptionKey::MaxTopicSize,
            OptionKey::LocalRetentionAge,
            OptionKey::LocalRetentionSize,
        ]
    );
}

fn assert_topic_option_keys_name_their_catalog_keys() {
    for (constant, key) in [
        (
            topic_option_keys::COMPRESSION_ALGORITHM,
            OptionKey::CompressionAlgorithm,
        ),
        (topic_option_keys::MESSAGE_EXPIRY, OptionKey::MessageExpiry),
        (topic_option_keys::MAX_TOPIC_SIZE, OptionKey::MaxTopicSize),
        (topic_option_keys::SEGMENT_SIZE, OptionKey::SegmentSize),
        (topic_option_keys::DURABILITY, OptionKey::Durability),
        (
            topic_option_keys::CONSUMER_OFFSET_DURABILITY,
            OptionKey::ConsumerOffsetDurability,
        ),
        (
            topic_option_keys::PARTITION_RESIZE_POLICY,
            OptionKey::PartitionResizePolicy,
        ),
        (
            topic_option_keys::MESSAGES_REQUIRED_TO_SAVE,
            OptionKey::MessagesRequiredToSave,
        ),
        (
            topic_option_keys::SIZE_OF_MESSAGES_REQUIRED_TO_SAVE,
            OptionKey::SizeOfMessagesRequiredToSave,
        ),
        (
            topic_option_keys::PREALLOCATE_SEGMENTS,
            OptionKey::PreallocateSegments,
        ),
        (
            topic_option_keys::REPLICATION_FACTOR,
            OptionKey::ReplicationFactor,
        ),
        (topic_option_keys::SEGMENT_MAX_AGE, OptionKey::SegmentMaxAge),
        (topic_option_keys::TIERED_STORAGE, OptionKey::TieredStorage),
        (
            topic_option_keys::LOCAL_RETENTION_AGE,
            OptionKey::LocalRetentionAge,
        ),
        (
            topic_option_keys::LOCAL_RETENTION_SIZE,
            OptionKey::LocalRetentionSize,
        ),
        (topic_option_keys::TOPIC_TYPE, OptionKey::TopicType),
        (topic_option_keys::GEO_MODE, OptionKey::GeoMode),
        (
            topic_option_keys::FRESH_UPLOAD_INTERVAL,
            OptionKey::FreshUploadInterval,
        ),
        (
            topic_option_keys::CONSUMER_OFFSET_UPLOAD_INTERVAL,
            OptionKey::ConsumerOffsetUploadInterval,
        ),
        (
            topic_option_keys::POSITIONS_PUBLISH_INTERVAL,
            OptionKey::PositionsPublishInterval,
        ),
        (
            topic_option_keys::TOMBSTONE_GRACE,
            OptionKey::TombstoneGrace,
        ),
        (
            topic_option_keys::POSITIONS_RESUME_TIMEOUT,
            OptionKey::PositionsResumeTimeout,
        ),
        (
            topic_option_keys::LONG_TERM_REWRITE_MAX_INTERVAL,
            OptionKey::LongTermRewriteMaxInterval,
        ),
        (topic_option_keys::READ_CACHE_SIZE, OptionKey::ReadCacheSize),
        (topic_option_keys::READ_AHEAD, OptionKey::ReadAhead),
    ] {
        assert_eq!(constant, key.to_string());
    }
}

#[test]
fn given_enable_only_option_when_creating_should_accept_on_and_off() {
    let key = OptionKey::TieredStorage;
    for enabled in [false, true] {
        let admitted = admit(
            OptionsScope::Topic,
            OptionOperation::Create,
            &block(&[(key, HeaderValue::from(enabled))]),
            &[],
            &OptionAdmissionContext::default(),
        )
        .unwrap();
        assert_eq!(
            admitted.explicit.get(&HeaderKey::from(key)),
            Some(&OptionValue::explicit(HeaderValue::from(enabled)))
        );
    }
}

#[test]
fn given_enable_only_option_when_updating_should_accept_on_and_refuse_off() {
    let key = OptionKey::TieredStorage;
    let update = |options: &WireOptions, reset: &[String]| {
        admit(
            OptionsScope::Topic,
            OptionOperation::Update,
            options,
            reset,
            &OptionAdmissionContext::default(),
        )
    };

    let admitted = update(&block(&[(key, HeaderValue::from(true))]), &[]).unwrap();
    assert_eq!(
        admitted.explicit.get(&HeaderKey::from(key)),
        Some(&OptionValue::explicit(HeaderValue::from(true)))
    );
    for off in [
        HeaderValue::from(false),
        HeaderValue::try_from("false").unwrap(),
    ] {
        assert_eq!(
            update(&block(&[(key, off)]), &[]),
            Err(IggyError::OptionNotUpdatable(key.to_string()))
        );
    }
    assert_eq!(
        update(&WireOptions::empty(), &[key.to_string()]),
        Err(IggyError::OptionNotUpdatable(key.to_string()))
    );
    let descriptor = key.descriptor();
    assert!(descriptor.is_updatable());
    assert!(!descriptor.is_resettable());
    assert_eq!(
        descriptor.flags(),
        OPTION_FLAG_UPDATABLE | OPTION_FLAG_CRITICAL
    );
}

#[test]
fn given_topic_type_and_geo_mode_when_admitted_should_store_canonical_names() {
    for (key, sent, stored) in [
        (OptionKey::TopicType, "normal", "normal"),
        (OptionKey::TopicType, "GEO", "geo"),
        (OptionKey::GeoMode, "geo", "geo"),
        (OptionKey::GeoMode, "Geo_Tiered", "geo_tiered"),
    ] {
        let admitted = admit(
            OptionsScope::Topic,
            OptionOperation::Create,
            &block(&[(key, HeaderValue::try_from(sent).unwrap())]),
            &[],
            &OptionAdmissionContext::default(),
        )
        .unwrap();
        assert_eq!(
            admitted.explicit.get(&HeaderKey::from(key)),
            Some(&OptionValue::explicit(
                HeaderValue::try_from(stored).unwrap()
            ))
        );
    }
    for (key, sent) in [
        (
            OptionKey::TopicType,
            HeaderValue::try_from("tiered").unwrap(),
        ),
        (OptionKey::TopicType, HeaderValue::from(true)),
        (OptionKey::GeoMode, HeaderValue::try_from("local").unwrap()),
        (OptionKey::GeoMode, HeaderValue::from(1u8)),
    ] {
        assert_eq!(
            canonical_value(key, &entry(key, &sent)),
            Err(IggyError::InvalidOptionValue(key.to_string()))
        );
    }
}

#[test]
fn given_topic_type_when_updated_should_refuse_it_and_take_a_geo_mode_but_never_reset_it() {
    let update = |set: &WireOptions, reset: &[String]| {
        admit(
            OptionsScope::Topic,
            OptionOperation::Update,
            set,
            reset,
            &OptionAdmissionContext::default(),
        )
        .map(|_| ())
    };
    let topic_type = OptionKey::TopicType;
    assert!(!topic_type.descriptor().is_updatable());
    assert_eq!(
        update(
            &block(&[(topic_type, HeaderValue::try_from("geo").unwrap())]),
            &[]
        ),
        Err(IggyError::OptionNotUpdatable(topic_type.to_string()))
    );
    assert_eq!(
        update(&WireOptions::empty(), &[topic_type.to_string()]),
        Err(IggyError::OptionNotUpdatable(topic_type.to_string()))
    );

    let geo_mode = OptionKey::GeoMode;
    assert!(geo_mode.descriptor().is_updatable());
    assert!(!geo_mode.descriptor().is_resettable());
    assert_eq!(
        update(
            &block(&[(geo_mode, HeaderValue::try_from("geo_tiered").unwrap())]),
            &[]
        ),
        Ok(())
    );
    assert_eq!(
        update(&WireOptions::empty(), &[geo_mode.to_string()]),
        Err(IggyError::OptionNotResettable(geo_mode.to_string()))
    );
    assert_eq!(topic_type.descriptor().flags(), OPTION_FLAG_CRITICAL);
    assert_eq!(
        geo_mode.descriptor().flags(),
        OPTION_FLAG_CRITICAL | OPTION_FLAG_UPDATABLE
    );
}

#[test]
fn given_topic_type_when_deriving_defaults_should_store_normal_and_no_geo_mode() {
    let derived = derived_defaults(OptionsScope::Topic, &ResourceOptions::new()).unwrap();
    assert_eq!(
        derived.get(&HeaderKey::from(OptionKey::TopicType)),
        Some(&OptionValue::derived(
            HeaderValue::try_from("normal").unwrap()
        ))
    );
    assert!(!derived.contains_key(&HeaderKey::from(OptionKey::GeoMode)));
    for scope in [OptionsScope::Stream, OptionsScope::User] {
        for key in [OptionKey::TopicType, OptionKey::GeoMode] {
            assert!(!key.descriptor().applies_to(scope));
        }
    }
}

/// The defaults a topic create with the explicit `entries` derives.
fn derived_for(entries: &[(OptionKey, &str)]) -> ResourceOptions {
    let explicit: ResourceOptions = entries
        .iter()
        .map(|(key, value)| {
            (
                HeaderKey::from(*key),
                OptionValue::explicit(HeaderValue::try_from(*value).unwrap()),
            )
        })
        .collect();
    derived_defaults(OptionsScope::Topic, &explicit).unwrap()
}

fn derived_entry(value: &str) -> OptionValue {
    OptionValue::derived(HeaderValue::try_from(value).unwrap())
}

#[test]
fn given_a_geo_topic_when_deriving_defaults_should_store_the_geo_mode_and_grow_only_partitions() {
    let mode = HeaderKey::from(OptionKey::GeoMode);
    let policy = HeaderKey::from(OptionKey::PartitionResizePolicy);

    let geo = derived_for(&[(OptionKey::TopicType, "geo")]);
    assert_eq!(geo.get(&mode).cloned(), Some(derived_entry("geo")));
    assert_eq!(geo.get(&policy).cloned(), Some(derived_entry("grow_only")));
    assert!(!geo.contains_key(&HeaderKey::from(OptionKey::TopicType)));
    let named = derived_for(&[
        (OptionKey::TopicType, "geo"),
        (OptionKey::GeoMode, "geo_tiered"),
        (OptionKey::PartitionResizePolicy, "grow_only"),
    ]);
    assert!(!named.contains_key(&mode));
    assert!(!named.contains_key(&policy));
    let normal = derived_for(&[(OptionKey::TopicType, "normal")]);
    assert!(!normal.contains_key(&mode));
    assert_eq!(normal.get(&policy).cloned(), Some(derived_entry("mutable")));
}

#[test]
fn given_a_topic_without_durability_when_deriving_defaults_should_derive_what_its_type_and_mode_set()
 {
    for (case, geo) in [
        ("no mode", derived_for(&[(OptionKey::TopicType, "geo")])),
        (
            "geo",
            derived_for(&[(OptionKey::TopicType, "geo"), (OptionKey::GeoMode, "geo")]),
        ),
        (
            "geo_tiered",
            derived_for(&[
                (OptionKey::TopicType, "geo"),
                (OptionKey::GeoMode, "geo_tiered"),
            ]),
        ),
    ] {
        for key in Durability::KEYS {
            assert_eq!(
                geo.get(&HeaderKey::from(key)).cloned(),
                Some(derived_entry("persisted")),
                "{case} {key}"
            );
        }
    }
    let tiered = ResourceOptions::from([(
        HeaderKey::from(OptionKey::TieredStorage),
        OptionValue::explicit(HeaderValue::from(true)),
    )]);
    for (case, derived) in [
        ("no type", derived_for(&[])),
        ("normal", derived_for(&[(OptionKey::TopicType, "normal")])),
        (
            "tiered",
            derived_defaults(OptionsScope::Topic, &tiered).unwrap(),
        ),
    ] {
        for key in Durability::KEYS {
            assert_eq!(
                derived.get(&HeaderKey::from(key)).cloned(),
                Some(derived_entry("replicated")),
                "{case} {key}"
            );
        }
    }
}

#[test]
fn given_a_geo_create_naming_a_malformed_durability_when_admitted_should_refuse_it() {
    for key in Durability::KEYS {
        let entries = [
            (OptionKey::TopicType, HeaderValue::try_from("geo").unwrap()),
            (key, HeaderValue::try_from("fast").unwrap()),
        ];
        let result = admit(
            OptionsScope::Topic,
            OptionOperation::Create,
            &block(&entries),
            &[],
            &OptionAdmissionContext::default(),
        );
        assert_eq!(
            result.err(),
            Some(IggyError::InvalidOptionValue(key.to_string())),
            "{key}"
        );
    }
}

#[test]
fn given_a_create_naming_a_durability_when_admitted_should_ignore_it_on_a_geo_topic_in_any_mode() {
    let admitted = |entries: &[(OptionKey, &str)]| {
        let entries: Vec<(OptionKey, HeaderValue)> = entries
            .iter()
            .map(|(key, value)| (*key, HeaderValue::try_from(*value).unwrap()))
            .collect();
        admit(
            OptionsScope::Topic,
            OptionOperation::Create,
            &block(&entries),
            &[],
            &OptionAdmissionContext::default(),
        )
        .unwrap()
        .explicit
    };

    for named in ["replicated", "persisted"] {
        let durabilities = [
            (OptionKey::Durability, named),
            (OptionKey::ConsumerOffsetDurability, named),
        ];
        let with_durabilities = |entries: &[(OptionKey, &'static str)]| {
            admitted(&[entries, &durabilities[..]].concat())
        };
        for geo in [
            with_durabilities(&[(OptionKey::TopicType, "geo")]),
            with_durabilities(&[(OptionKey::TopicType, "geo"), (OptionKey::GeoMode, "geo")]),
            with_durabilities(&[
                (OptionKey::TopicType, "geo"),
                (OptionKey::GeoMode, "geo_tiered"),
            ]),
            with_durabilities(&[
                (OptionKey::TopicType, "geo"),
                (OptionKey::GeoMode, "geo_link"),
            ]),
        ] {
            let derived = derived_defaults(OptionsScope::Topic, &geo).unwrap();
            for key in Durability::KEYS {
                let key = HeaderKey::from(key);
                assert!(!geo.contains_key(&key), "{named} {key:?} is ignored");
                assert_eq!(
                    derived.get(&key).cloned(),
                    Some(derived_entry("persisted")),
                    "{named} {key:?}"
                );
            }
        }
        for (case, kept) in [
            ("no type", with_durabilities(&[])),
            (
                "normal",
                with_durabilities(&[(OptionKey::TopicType, "normal")]),
            ),
        ] {
            for key in Durability::KEYS {
                assert_eq!(
                    kept.get(&HeaderKey::from(key)),
                    Some(&OptionValue::explicit(
                        HeaderValue::try_from(named).unwrap()
                    )),
                    "{case} keeps {named} {key}"
                );
            }
        }
    }
}

#[test]
fn given_stored_replicated_durabilities_when_storing_the_fixed_durability_should_replace_them_on_every_geo_and_shadow_topic()
 {
    let stored = |entries: &[(OptionKey, &str)]| -> ResourceOptions {
        entries
            .iter()
            .chain(&[
                (OptionKey::Durability, "replicated"),
                (OptionKey::ConsumerOffsetDurability, "replicated"),
            ])
            .map(|(key, value)| {
                (
                    HeaderKey::from(*key),
                    OptionValue::explicit(HeaderValue::try_from(*value).unwrap()),
                )
            })
            .collect()
    };
    let geo = stored(&[(OptionKey::TopicType, "geo")]);
    let geo_tiered = stored(&[
        (OptionKey::TopicType, "geo"),
        (OptionKey::GeoMode, "geo_tiered"),
    ]);
    let geo_link = stored(&[
        (OptionKey::TopicType, "geo"),
        (OptionKey::GeoMode, "geo_link"),
    ]);
    let normal = stored(&[]);

    for (case, mut options, shadow, fixed) in [
        ("geo", geo, None, true),
        ("geo_tiered", geo_tiered, None, true),
        ("geo_link", geo_link, None, true),
        ("normal", normal.clone(), None, false),
        ("shadow of geo", normal.clone(), Some(GeoMode::Geo), true),
        (
            "shadow of geo_tiered",
            normal.clone(),
            Some(GeoMode::GeoTiered),
            true,
        ),
        ("shadow of geo_link", normal, Some(GeoMode::GeoLink), true),
    ] {
        let before = options.clone();
        let resolved = fix_options_by_mode(&mut options, shadow);
        let mut stored = TopicResolvedOptions::from(&options);
        // Only the shadow record says that a topic is the shadow of a
        // `geo_link` topic: its stored options are a normal topic's.
        stored.runtime.geo_link_shadow = shadow == Some(GeoMode::GeoLink);
        assert_eq!(resolved, stored, "{case} resolves what it stores");
        if let Some(geo_mode) = shadow {
            // A read of a shadow topic reports what is stored.
            project_shadow_topic(&mut options, geo_mode).unwrap();
            assert_eq!(
                options
                    .get(&HeaderKey::from(OptionKey::PartitionResizePolicy))
                    .cloned(),
                Some(derived_entry("grow_only")),
                "{case} reports the policy of a geo topic"
            );
        }
        for key in Durability::KEYS {
            let key = HeaderKey::from(key);
            let expected = if fixed {
                Some(derived_entry("persisted"))
            } else {
                before.get(&key).cloned()
            };
            assert_eq!(options.get(&key).cloned(), expected, "{case} {key:?}");
        }
    }
}

#[test]
fn given_a_topic_in_each_mode_when_fixing_its_options_should_tier_a_geo_link_topic_and_its_shadow()
{
    let stored = |entries: &[(OptionKey, HeaderValue)], explicit: bool| -> ResourceOptions {
        entries
            .iter()
            .map(|(key, value)| {
                let value = if explicit {
                    OptionValue::explicit(value.clone())
                } else {
                    OptionValue::derived(value.clone())
                };
                (HeaderKey::from(*key), value)
            })
            .collect()
    };
    let text = |value: &str| HeaderValue::try_from(value).unwrap();
    let tiered_key = HeaderKey::from(OptionKey::TieredStorage);
    let geo_link = [
        (OptionKey::TopicType, text("geo")),
        (OptionKey::GeoMode, text("geo_link")),
    ];

    let mut origin = stored(&geo_link, true);
    let resolved = fix_options_by_mode(&mut origin, None);
    assert_eq!(
        origin.get(&tiered_key),
        Some(&OptionValue::derived(HeaderValue::from(true)))
    );
    assert!(resolved.tiered_storage && resolved.runtime.tiered_storage);
    assert!(resolved.runtime.geo_link_origin && !resolved.runtime.geo_link_shadow);

    // A stored `false` from before the mode fixed the key is replaced.
    let mut stale = stored(&geo_link, true);
    stale.insert(
        tiered_key.clone(),
        OptionValue::derived(HeaderValue::from(false)),
    );
    assert!(fix_options_by_mode(&mut stale, None).tiered_storage);
    assert_eq!(
        stale.get(&tiered_key),
        Some(&OptionValue::derived(HeaderValue::from(true)))
    );

    // A create that named it keeps its explicit entry.
    let mut named = stored(&geo_link, true);
    named.insert(
        tiered_key.clone(),
        OptionValue::explicit(HeaderValue::from(true)),
    );
    assert!(fix_options_by_mode(&mut named, None).tiered_storage);
    assert_eq!(
        named.get(&tiered_key),
        Some(&OptionValue::explicit(HeaderValue::from(true)))
    );

    let mut shadow = ResourceOptions::new();
    let resolved = fix_options_by_mode(&mut shadow, Some(GeoMode::GeoLink));
    assert_eq!(
        shadow.get(&tiered_key),
        Some(&OptionValue::derived(HeaderValue::from(true)))
    );
    assert_eq!(resolved.topic_type, TopicType::Normal);
    assert!(resolved.tiered_storage && resolved.runtime.tiered_storage);
    assert!(resolved.runtime.geo_link_shadow);
    assert!(!resolved.runtime.geo_link_origin && !resolved.runtime.geo_topic);
    assert!(!resolved.runtime.places_batches && !resolved.runtime.awaits_topic_object());
    assert_eq!(resolved.runtime.durability, Durability::Persisted);
    assert_eq!(
        resolved.runtime.consumer_offset_durability,
        Durability::Persisted
    );

    for (case, mut options, shadow) in [
        (
            "geo",
            stored(&[(OptionKey::TopicType, text("geo"))], true),
            None,
        ),
        ("normal", ResourceOptions::new(), None),
        ("shadow of geo", ResourceOptions::new(), Some(GeoMode::Geo)),
        (
            "shadow of geo_tiered",
            ResourceOptions::new(),
            Some(GeoMode::GeoTiered),
        ),
    ] {
        let resolved = fix_options_by_mode(&mut options, shadow);
        assert_eq!(options.get(&tiered_key), None, "{case}");
        assert!(!resolved.tiered_storage, "{case}");
        assert!(!resolved.runtime.geo_link_shadow, "{case}");
        assert!(!resolved.runtime.geo_link_origin, "{case}");
    }
}

#[test]
fn given_a_stored_geo_topic_when_admitting_an_update_should_refuse_any_key() {
    let stored = |topic_type: &str| OptionAdmissionContext {
        current: Some(
            [(
                HeaderKey::from(OptionKey::TopicType),
                OptionValue::explicit(HeaderValue::try_from(topic_type).unwrap()),
            )]
            .into(),
        ),
        create_columns: OptionColumns::default(),
    };
    let expiry = block(&[(OptionKey::MessageExpiry, HeaderValue::from(9u64))]);
    let rename = block(&[(OptionKey::Name, HeaderValue::try_from("renamed").unwrap())]);
    let reset = [OptionKey::MessageExpiry.to_string()];
    let update = |set: &WireOptions, reset: &[String], context: &OptionAdmissionContext| {
        admit(
            OptionsScope::Topic,
            OptionOperation::Update,
            set,
            reset,
            context,
        )
        .map(|_| ())
    };

    let geo = stored("geo");
    for (set, reset, key) in [
        (&expiry, &[][..], OptionKey::MessageExpiry),
        (&WireOptions::empty(), &reset[..], OptionKey::MessageExpiry),
        (&rename, &[][..], OptionKey::Name),
    ] {
        assert_eq!(
            update(set, reset, &geo),
            Err(IggyError::OptionNotUpdatable(key.to_string()))
        );
    }
    for (key, value) in [
        (
            OptionKey::GeoMode,
            HeaderValue::try_from("geo_tiered").unwrap(),
        ),
        (OptionKey::LocalRetentionAge, HeaderValue::from(9u64)),
        (OptionKey::LocalRetentionSize, HeaderValue::from(4096u64)),
    ] {
        assert_eq!(update(&block(&[(key, value)]), &[], &geo), Ok(()), "{key}");
    }
    assert_eq!(update(&expiry, &[], &stored("normal")), Ok(()));
    assert_eq!(
        update(&expiry, &[], &OptionAdmissionContext::default()),
        Ok(())
    );
}

#[test]
fn given_a_stored_topic_when_admitting_an_update_should_take_the_read_cache_keys_of_any_type() {
    let stored = |topic_type: &str| OptionAdmissionContext {
        current: Some(
            [(
                HeaderKey::from(OptionKey::TopicType),
                OptionValue::explicit(HeaderValue::try_from(topic_type).unwrap()),
            )]
            .into(),
        ),
        create_columns: OptionColumns::default(),
    };
    let update = |set: &WireOptions, context: &OptionAdmissionContext| {
        admit(
            OptionsScope::Topic,
            OptionOperation::Update,
            set,
            &[],
            context,
        )
        .map(|admitted| admitted.explicit)
    };
    let read_cache = block(&[
        (OptionKey::ReadCacheSize, HeaderValue::from(0u64)),
        (
            OptionKey::ReadAhead,
            HeaderValue::try_from("1 MiB").unwrap(),
        ),
    ]);
    let duration = block(&[(OptionKey::TombstoneGrace, HeaderValue::from(9u64))]);

    for context in [
        stored("geo"),
        stored("normal"),
        OptionAdmissionContext::default(),
    ] {
        let explicit = update(&read_cache, &context).expect("read cache keys are taken");
        assert_eq!(
            explicit.get(&HeaderKey::from(OptionKey::ReadCacheSize)),
            Some(&OptionValue::explicit(HeaderValue::from(0u64)))
        );
        assert_eq!(
            explicit.get(&HeaderKey::from(OptionKey::ReadAhead)),
            Some(&OptionValue::explicit(HeaderValue::from(1u64 << 20)))
        );
    }
    assert!(update(&duration, &stored("geo")).is_ok());
    assert_eq!(
        update(&duration, &stored("normal")),
        Err(IggyError::InvalidOptionValue(
            OptionKey::TombstoneGrace.to_string()
        )),
        "a normal topic still has no durations"
    );
    let beside_expiry = block(&[
        (OptionKey::ReadAhead, HeaderValue::from(1u64 << 20)),
        (OptionKey::MessageExpiry, HeaderValue::from(9u64)),
    ]);
    assert_eq!(
        update(&beside_expiry, &stored("geo")),
        Err(IggyError::OptionNotUpdatable(
            OptionKey::MessageExpiry.to_string()
        ))
    );
    assert!(update(&beside_expiry, &stored("normal")).is_ok());
}

#[test]
fn given_read_cache_keys_when_described_should_be_updatable_topic_sizes_without_a_default() {
    for key in TopicReadCache::KEYS {
        let descriptor = key.descriptor();
        assert_eq!(descriptor.scopes, TOPIC_ONLY, "{key}");
        assert_eq!(descriptor.kind, HeaderKind::Uint64, "{key}");
        assert_eq!(descriptor.storage, OptionStorage::Map, "{key}");
        assert!(descriptor.is_updatable(), "{key}");
        assert!(!descriptor.is_resettable(), "{key}");
        assert_eq!(descriptor.flags(), OPTION_FLAG_UPDATABLE, "{key}");
        assert_eq!(descriptor.default_value(), Ok(None), "{key}");
        assert!(key.is_geo_updatable() && !key.is_geo_duration(), "{key}");
        assert_eq!(
            admit(
                OptionsScope::Topic,
                OptionOperation::Update,
                &WireOptions::empty(),
                &[key.to_string()],
                &OptionAdmissionContext::default(),
            )
            .map(|_| ()),
            Err(IggyError::OptionNotResettable(key.to_string()))
        );
    }
}

#[test]
fn given_unlimited_for_a_read_cache_key_when_canonicalizing_should_refuse_it() {
    for key in [OptionKey::ReadCacheSize, OptionKey::ReadAhead] {
        for unlimited in ["unlimited", "Unlimited"] {
            assert_eq!(
                canonical_value(key, &entry(key, &HeaderValue::try_from(unlimited).unwrap())),
                Err(IggyError::InvalidOptionValue(key.to_string())),
                "{key} = {unlimited}"
            );
        }
    }
    let other = OptionKey::SizeOfMessagesRequiredToSave;
    assert!(
        canonical_value(
            other,
            &entry(other, &HeaderValue::try_from("unlimited").unwrap())
        )
        .is_ok(),
        "another byte-size key still reads it as 0"
    );
}

#[test]
fn given_read_cache_values_when_canonicalizing_should_keep_zero_and_refuse_values_below_the_floor()
{
    for (key, floor) in [
        (OptionKey::ReadCacheSize, TOPIC_READ_CACHE_SIZE_MIN),
        (OptionKey::ReadAhead, TOPIC_READ_AHEAD_MIN),
    ] {
        for kept in [0, floor, u64::MAX] {
            assert_eq!(
                canonical_value(key, &entry(key, &HeaderValue::from(kept))),
                Ok(Some(HeaderValue::from(kept))),
                "{key} = {kept}"
            );
        }
        for refused in [
            HeaderValue::from(1u64),
            HeaderValue::from(floor - 1),
            HeaderValue::try_from("64 KiB").unwrap(),
            HeaderValue::from(true),
        ] {
            assert_eq!(
                canonical_value(key, &entry(key, &refused)),
                Err(IggyError::InvalidOptionValue(key.to_string())),
                "{key} = {refused:?}"
            );
        }
        assert_eq!(
            canonical_value(key, &entry(key, &HeaderValue::try_from("16 MiB").unwrap())),
            Ok(Some(HeaderValue::from(16u64 << 20)))
        );
        for operation in [OptionOperation::Create, OptionOperation::Update] {
            let admitted = admit(
                OptionsScope::Topic,
                operation,
                &block(&[(key, HeaderValue::try_from("0").unwrap())]),
                &[],
                &OptionAdmissionContext::default(),
            )
            .expect("zero is a value");
            assert_eq!(
                admitted.explicit.get(&HeaderKey::from(key)),
                Some(&OptionValue::explicit(HeaderValue::from(0u64))),
                "{operation:?} keeps {key} = 0"
            );
        }
    }
    assert_eq!(TOPIC_READ_CACHE_SIZE_MIN, 512 * 1024);
    assert_eq!(TOPIC_READ_AHEAD_MIN, 128 * 1024);
}

#[test]
fn given_local_retention_sentinels_when_decoding_should_set_nothing() {
    for key in [OptionKey::LocalRetentionAge, OptionKey::LocalRetentionSize] {
        assert_eq!(
            canonical_value(key, &entry(key, &HeaderValue::from(0u64))),
            Ok(None)
        );
        assert_eq!(
            canonical_value(key, &entry(key, &HeaderValue::from(u64::MAX))),
            Ok(Some(HeaderValue::from(u64::MAX)))
        );
    }
    assert_eq!(
        canonical_value(
            OptionKey::LocalRetentionAge,
            &entry(
                OptionKey::LocalRetentionAge,
                &HeaderValue::try_from("6h").unwrap()
            )
        ),
        Ok(Some(HeaderValue::from(6 * 3_600_000_000u64)))
    );
    assert_eq!(
        canonical_value(
            OptionKey::LocalRetentionSize,
            &entry(
                OptionKey::LocalRetentionSize,
                &HeaderValue::try_from("10 GiB").unwrap()
            )
        ),
        Ok(Some(HeaderValue::from(10u64 << 30)))
    );
}

#[test]
fn given_an_update_when_patching_should_reset_then_set_over_the_stored_map() {
    let stored: ResourceOptions = [
        (
            HeaderKey::from(OptionKey::MessageExpiry),
            OptionValue::explicit(HeaderValue::from(7u64)),
        ),
        (
            HeaderKey::from(OptionKey::LocalRetentionAge),
            OptionValue::explicit(HeaderValue::from(5u64)),
        ),
    ]
    .into();
    let admitted = admit(
        OptionsScope::Topic,
        OptionOperation::Update,
        &block(&[(OptionKey::MessageExpiry, HeaderValue::from(9u64))]),
        &[OptionKey::LocalRetentionAge.to_string()],
        &OptionAdmissionContext::default(),
    )
    .unwrap();

    let patched = admitted.patched(&stored).unwrap();

    assert_eq!(
        patched.get(&HeaderKey::from(OptionKey::MessageExpiry)),
        Some(&OptionValue::explicit(HeaderValue::from(9u64)))
    );
    assert_eq!(
        patched.get(&HeaderKey::from(OptionKey::LocalRetentionAge)),
        Some(&OptionValue::derived(HeaderValue::from(
            DEFAULT_LOCAL_RETENTION_AGE
        )))
    );
}

#[test]
fn given_canonical_and_text_values_when_decoding_should_match_typed_values() {
    for (key, input, expected) in decodable_cases() {
        let canonical = canonical_value(key, &entry(key, &input))
            .unwrap_or_else(|error| panic!("{key} {input:?}: {error}"))
            .expect("not a sentinel");
        assert_eq!(canonical, expected, "{key}");
    }
    let invalid_cases: Vec<(OptionKey, HeaderValue)> = vec![
        (OptionKey::CompressionAlgorithm, HeaderValue::from(9u8)),
        (OptionKey::MessageExpiry, HeaderValue::from(7u32)),
        (
            OptionKey::MessageExpiry,
            HeaderValue::try_from("99999999999999999999").unwrap(),
        ),
        (OptionKey::MessagesRequiredToSave, HeaderValue::from(0u32)),
        (OptionKey::MessagesRequiredToSave, HeaderValue::from(7u64)),
        (
            OptionKey::MessagesRequiredToSave,
            HeaderValue::from(MAX_MESSAGES_REQUIRED_TO_SAVE + 1),
        ),
        (
            OptionKey::SizeOfMessagesRequiredToSave,
            HeaderValue::from(MAX_SIZE_OF_MESSAGES_REQUIRED_TO_SAVE + 1),
        ),
        (OptionKey::PreallocateSegments, HeaderValue::from(2u8)),
        (
            OptionKey::Durability,
            HeaderValue::try_from("eventually").unwrap(),
        ),
    ];
    for (key, input) in invalid_cases {
        assert_eq!(
            canonical_value(key, &entry(key, &input)),
            Err(IggyError::InvalidOptionValue(key.to_string())),
            "{key} {input:?}"
        );
    }
}

/// Each key with an input value and the canonical value it decodes to.
fn decodable_cases() -> Vec<(OptionKey, HeaderValue, HeaderValue)> {
    vec![
        (
            OptionKey::CompressionAlgorithm,
            HeaderValue::from(2u8),
            HeaderValue::try_from("gzip").unwrap(),
        ),
        (
            OptionKey::CompressionAlgorithm,
            HeaderValue::try_from("gzip").unwrap(),
            HeaderValue::try_from("gzip").unwrap(),
        ),
        (
            OptionKey::MessageExpiry,
            HeaderValue::try_from("5s").unwrap(),
            HeaderValue::from(5_000_000u64),
        ),
        (
            OptionKey::MessageExpiry,
            HeaderValue::try_from("18446744073709551614").unwrap(),
            HeaderValue::from(u64::MAX - 1),
        ),
        (
            OptionKey::MaxTopicSize,
            HeaderValue::try_from("2 GiB").unwrap(),
            HeaderValue::from(2u64 * 1024 * 1024 * 1024),
        ),
        (
            OptionKey::SegmentSize,
            HeaderValue::try_from("128MiB").unwrap(),
            HeaderValue::from(134_217_728u64),
        ),
        (
            OptionKey::Durability,
            HeaderValue::try_from("persisted").unwrap(),
            HeaderValue::try_from("persisted").unwrap(),
        ),
        (
            OptionKey::ConsumerOffsetDurability,
            HeaderValue::try_from("replicated").unwrap(),
            HeaderValue::try_from("replicated").unwrap(),
        ),
        (
            OptionKey::PartitionResizePolicy,
            HeaderValue::try_from("fixed").unwrap(),
            HeaderValue::try_from("fixed").unwrap(),
        ),
        (
            OptionKey::MessagesRequiredToSave,
            HeaderValue::try_from("64").unwrap(),
            HeaderValue::from(64u32),
        ),
        (
            OptionKey::MessagesRequiredToSave,
            HeaderValue::from(64u32),
            HeaderValue::from(64u32),
        ),
        (
            OptionKey::SizeOfMessagesRequiredToSave,
            HeaderValue::try_from("4KiB").unwrap(),
            HeaderValue::from(4096u64),
        ),
        (
            OptionKey::PreallocateSegments,
            HeaderValue::try_from("true").unwrap(),
            HeaderValue::from(true),
        ),
        (
            OptionKey::PreallocateSegments,
            HeaderValue::from(false),
            HeaderValue::from(false),
        ),
    ]
}

#[test]
fn given_replication_factor_when_decoding_should_accept_only_supported_group_sizes() {
    let key = OptionKey::ReplicationFactor;
    for (input, expected) in [
        (HeaderValue::from(1u32), 1u32),
        (HeaderValue::try_from("3").unwrap(), 3),
        (
            HeaderValue::from(MAX_REPLICATION_FACTOR),
            MAX_REPLICATION_FACTOR,
        ),
    ] {
        assert_eq!(
            canonical_value(key, &entry(key, &input)),
            Ok(Some(HeaderValue::from(expected))),
            "{input:?}"
        );
    }
    for input in [
        HeaderValue::from(0u32),
        HeaderValue::from(MAX_REPLICATION_FACTOR + 1),
        HeaderValue::try_from("0").unwrap(),
    ] {
        assert_eq!(
            canonical_value(key, &entry(key, &input)),
            Err(IggyError::InvalidReplicationFactor),
            "{input:?}"
        );
    }
    assert_eq!(
        canonical_value(key, &entry(key, &HeaderValue::try_from("three").unwrap())),
        Err(IggyError::InvalidOptionValue(key.to_string()))
    );
}

#[test]
fn given_create_only_option_when_resetting_should_reject_not_updatable() {
    for key in [OptionKey::SegmentSize, OptionKey::Durability] {
        assert_eq!(
            admit(
                OptionsScope::Topic,
                OptionOperation::Update,
                &WireOptions::empty(),
                &[key.to_string()],
                &OptionAdmissionContext::default(),
            ),
            Err(IggyError::OptionNotUpdatable(key.to_string()))
        );
    }
    assert_eq!(
        admit(
            OptionsScope::Topic,
            OptionOperation::Update,
            &WireOptions::empty(),
            &[OptionKey::Name.to_string()],
            &OptionAdmissionContext::default(),
        ),
        Err(IggyError::OptionNotResettable(OptionKey::Name.to_string()))
    );
    let admitted = admit(
        OptionsScope::Topic,
        OptionOperation::Update,
        &WireOptions::empty(),
        &[OptionKey::MaxTopicSize.to_string()],
        &OptionAdmissionContext::default(),
    )
    .expect("a mutable key with a default resets");
    assert_eq!(admitted.reset, [OptionKey::MaxTopicSize]);
    for scope in [OptionsScope::Stream, OptionsScope::User] {
        for key in descriptors_for(scope).map(|descriptor| descriptor.key) {
            assert!(
                admit(
                    scope,
                    OptionOperation::Update,
                    &WireOptions::empty(),
                    &[key.to_string()],
                    &OptionAdmissionContext::default(),
                )
                .is_err(),
                "{key} must not reset in {scope}"
            );
        }
    }
}

#[test]
fn given_fixed_create_columns_when_repeated_in_options_should_reject() {
    assert_eq!(
        admit(
            OptionsScope::Stream,
            OptionOperation::Create,
            &block(&[(OptionKey::Name, HeaderValue::try_from("shadow").unwrap())]),
            &[],
            &OptionAdmissionContext::default(),
        ),
        Err(IggyError::InvalidOptionValue(OptionKey::Name.to_string()))
    );
    assert_eq!(
        admit(
            OptionsScope::User,
            OptionOperation::Create,
            &block(&[(OptionKey::Status, HeaderValue::try_from("active").unwrap())]),
            &[],
            &OptionAdmissionContext::default(),
        ),
        Err(IggyError::InvalidOptionValue(OptionKey::Status.to_string()))
    );
    let admitted = admit(
        OptionsScope::User,
        OptionOperation::Update,
        &block(&[
            (
                OptionKey::Status,
                HeaderValue::try_from("inactive").unwrap(),
            ),
            (
                OptionKey::Username,
                HeaderValue::try_from("renamed").unwrap(),
            ),
        ]),
        &[],
        &OptionAdmissionContext::default(),
    )
    .expect("columns patch through an update");
    assert_eq!(admitted.columns.status, Some(UserStatus::Inactive));
    assert_eq!(admitted.columns.username.as_deref(), Some("renamed"));
    assert!(admitted.explicit.is_empty());
    assert_eq!(
        admit(
            OptionsScope::User,
            OptionOperation::Update,
            &block(&[(OptionKey::Username, HeaderValue::try_from("ab").unwrap())]),
            &[],
            &OptionAdmissionContext::default(),
        ),
        Err(IggyError::InvalidUsername)
    );
    assert_eq!(
        admit(
            OptionsScope::Topic,
            OptionOperation::Update,
            &block(&[(OptionKey::Name, HeaderValue::from(7u32))]),
            &[],
            &OptionAdmissionContext::default(),
        ),
        Err(IggyError::InvalidTopicName)
    );
}

#[test]
fn given_update_of_only_zero_sentinels_when_admitting_should_refuse_it_as_empty() {
    for entries in [
        vec![(OptionKey::MessageExpiry, HeaderValue::from(0u64))],
        vec![
            (OptionKey::MaxTopicSize, HeaderValue::from(0u64)),
            (OptionKey::MessageExpiry, HeaderValue::from(0u64)),
        ],
    ] {
        assert_eq!(
            admit(
                OptionsScope::Topic,
                OptionOperation::Update,
                &block(&entries),
                &[],
                &OptionAdmissionContext::default(),
            )
            .err(),
            Some(IggyError::InvalidCommand),
            "{entries:?}"
        );
    }
}

#[test]
fn given_topic_sentinels_when_canonicalizing_should_preserve_existing_provenance_rules() {
    let admitted = admit(
        OptionsScope::Topic,
        OptionOperation::Update,
        &block(&[
            (OptionKey::MessageExpiry, HeaderValue::from(0u64)),
            (OptionKey::MaxTopicSize, HeaderValue::from(0u64)),
            (OptionKey::Name, HeaderValue::try_from("orders").unwrap()),
        ]),
        &[],
        &OptionAdmissionContext::default(),
    )
    .expect("zero sentinels next to a rename are accepted");
    assert!(
        admitted.explicit.is_empty(),
        "a zero sentinel leaves the stored value and its provenance alone"
    );
    let admitted = admit(
        OptionsScope::Topic,
        OptionOperation::Update,
        &block(&[(
            OptionKey::MessageExpiry,
            HeaderValue::try_from("1 day").unwrap(),
        )]),
        &[OptionKey::MaxTopicSize.to_string()],
        &OptionAdmissionContext::default(),
    )
    .expect("set and reset");
    assert_eq!(
        admitted.explicit[&HeaderKey::from(OptionKey::MessageExpiry)],
        OptionValue::explicit(HeaderValue::from(86_400_000_000u64))
    );
    assert_eq!(admitted.reset, [OptionKey::MaxTopicSize]);
}

#[test]
fn given_oversized_patch_result_when_admitting_should_reject_without_mutation() {
    let mut current = ResourceOptions::new();
    for index in 0..iggy_binary_protocol::MAX_OPTIONS {
        current.insert(
            HeaderKey::try_from(format!("future_key_{index:05}").as_str()).unwrap(),
            OptionValue::explicit(HeaderValue::from(1u8)),
        );
    }
    let context = OptionAdmissionContext {
        current: Some(current.clone()),
        ..OptionAdmissionContext::default()
    };
    assert!(matches!(
        admit(
            OptionsScope::Topic,
            OptionOperation::Update,
            &block(&[(OptionKey::MessageExpiry, HeaderValue::from(9u64))]),
            &[],
            &context,
        ),
        Err(IggyError::OptionsBlockTooLarge(_))
    ));
    assert_eq!(context.current, Some(current));
}

#[test]
fn given_patch_result_at_the_byte_cap_when_admitting_should_admit_it_but_not_one_byte_more() {
    let filler_key = |index: usize| {
        HeaderKey::try_from(format!("future_key_{index:05}").as_str()).expect("valid key")
    };
    let filler_value =
        |length: usize| HeaderValue::try_from(vec![1u8; length].as_slice()).expect("fits");
    let mut current = ResourceOptions::new();
    for key in [OptionKey::MessageExpiry, OptionKey::MaxTopicSize] {
        current.insert(
            HeaderKey::from(key),
            OptionValue::explicit(HeaderValue::from(1u8)),
        );
    }
    for index in 0..355 {
        current.insert(filler_key(index), OptionValue::explicit(filler_value(255)));
    }
    let patch = block(&[(OptionKey::MessageExpiry, HeaderValue::from(9u64))]);
    let reset = [OptionKey::MaxTopicSize.to_string()];
    let mut resulting = current.clone();
    resulting.insert(
        HeaderKey::from(OptionKey::MessageExpiry),
        OptionValue::explicit(HeaderValue::from(9u64)),
    );
    resulting.insert(
        HeaderKey::from(OptionKey::MaxTopicSize),
        OptionValue::derived(
            OptionKey::MaxTopicSize
                .descriptor()
                .default_value()
                .expect("default encodes")
                .expect("has a default"),
        ),
    );
    let resulting_size = resource_options_to_wire(&resulting, OptionsProvenance::All)
        .expect("under the cap")
        .as_bytes()
        .len();
    // The last entry's kinds, lengths and 16-byte key.
    let free = iggy_binary_protocol::MAX_OPTIONS_BYTES - resulting_size - 26;
    assert!(
        (1..255).contains(&free),
        "the last value fits a header value"
    );
    let admit_with_last_value = |length: usize| {
        let mut current = current.clone();
        current.insert(filler_key(355), OptionValue::explicit(filler_value(length)));
        let context = OptionAdmissionContext {
            current: Some(current),
            ..OptionAdmissionContext::default()
        };
        admit(
            OptionsScope::Topic,
            OptionOperation::Update,
            &patch,
            &reset,
            &context,
        )
    };

    assert!(admit_with_last_value(free).is_ok(), "exactly at the cap");
    assert!(matches!(
        admit_with_last_value(free + 1),
        Err(IggyError::OptionsBlockTooLarge(_))
    ));
}

#[test]
fn given_unknown_critical_option_when_projecting_should_refuse_without_echoing_value() {
    let mut stored = ResourceOptions::new();
    stored.insert(
        HeaderKey::try_from("future_secret").unwrap(),
        OptionValue::explicit(HeaderValue::try_from("do-not-echo").unwrap()),
    );
    stored.insert(
        HeaderKey::from(OptionKey::CriticalKeys),
        OptionValue::derived(HeaderValue::try_from("future_secret").unwrap()),
    );
    assert_eq!(
        public_options(OptionsScope::Stream, &stored),
        Err(IggyError::UnsupportedCriticalOption(
            "future_secret".to_owned()
        ))
    );

    let mut stored = ResourceOptions::new();
    stored.insert(
        HeaderKey::try_from("future_tuning").unwrap(),
        OptionValue::explicit(HeaderValue::from(5u64)),
    );
    stored.insert(
        HeaderKey::from(OptionKey::MessageExpiry),
        OptionValue::derived(HeaderValue::from(9u64)),
    );
    let public = public_options(OptionsScope::Stream, &stored)
        .expect("non-critical unknown keys round-trip");
    assert_eq!(
        public[&HeaderKey::try_from("future_tuning").unwrap()],
        OptionValue::explicit(HeaderValue::from(5u64))
    );
    assert_eq!(
        public[&HeaderKey::from(OptionKey::EncryptionKeySource)],
        OptionValue::derived(HeaderValue::try_from("none").unwrap())
    );
    assert!(!public.contains_key(&HeaderKey::from(OptionKey::EncryptionKeyFingerprint)));
    assert!(!public.contains_key(&HeaderKey::from(OptionKey::EncryptionKekFingerprint)));
}

#[test]
fn given_wrap_set_when_projecting_stream_should_report_origin_and_both_fingerprints() {
    let context = crate::ServerKeyContext::from_config(
        "/rvT1xP4V8u1EAhk4xDdqzqM2UOPXyy9XYkl4uRShgE=",
        &[],
        true,
    )
    .unwrap();
    let key = StreamEncryptionKey::try_from([5u8; 32].as_slice()).unwrap();
    for (origin, source) in [
        (StreamKeyOrigin::Client, "stream"),
        (StreamKeyOrigin::Server, "server"),
    ] {
        let set = WrapSet::from(context.wrap(&key, origin).unwrap());
        let mut stored = ResourceOptions::new();
        stored.insert(
            HeaderKey::from(OptionKey::EncryptionKeyWrapped),
            OptionValue::explicit(HeaderValue::try_from(set.as_ref()).unwrap()),
        );
        stored.insert(
            HeaderKey::from(OptionKey::CriticalKeys),
            OptionValue::explicit(
                critical_keys_marker(&[OptionKey::EncryptionKeyWrapped]).unwrap(),
            ),
        );
        let public = public_options(OptionsScope::Stream, &stored).unwrap();
        let text = |key: OptionKey| {
            public[&HeaderKey::from(key)]
                .value
                .as_str()
                .unwrap()
                .to_owned()
        };
        assert_eq!(text(OptionKey::EncryptionKeySource), source);
        assert_eq!(text(OptionKey::EncryptionKeyFingerprint), key.fingerprint());
        assert_eq!(
            text(OptionKey::EncryptionKekFingerprint),
            context.kek_fingerprint().unwrap()
        );
        assert!(!public.contains_key(&HeaderKey::from(OptionKey::EncryptionKeyWrapped)));
        assert!(!public.contains_key(&HeaderKey::from(OptionKey::CriticalKeys)));
    }
}

#[test]
fn given_malformed_critical_marker_when_resolving_should_mark_unavailable() {
    let wrapped = crate::ServerKeyContext::from_config(
        "/rvT1xP4V8u1EAhk4xDdqzqM2UOPXyy9XYkl4uRShgE=",
        &[],
        false,
    )
    .unwrap()
    .wrap(
        &StreamEncryptionKey::try_from([5u8; 32].as_slice()).unwrap(),
        StreamKeyOrigin::Client,
    )
    .unwrap();
    let with_wrapped = |marker: Option<&str>| {
        let mut stored = ResourceOptions::new();
        stored.insert(
            HeaderKey::from(OptionKey::EncryptionKeyWrapped),
            OptionValue::derived(HeaderValue::try_from(wrapped.as_ref()).unwrap()),
        );
        if let Some(marker) = marker {
            stored.insert(
                HeaderKey::from(OptionKey::CriticalKeys),
                OptionValue::derived(HeaderValue::try_from(marker).unwrap()),
            );
        }
        stored
    };
    assert_eq!(
        check_critical_options(&with_wrapped(Some("encryption_key_wrapped"))),
        Ok(())
    );
    assert_eq!(check_critical_options(&with_wrapped(None)), Ok(()));
    for marker in [
        "encryption_key_wrapped,encryption_key_wrapped",
        "encryption_key_wrapped,",
        "Encryption_key_wrapped",
        "zz_unknown,encryption_key_wrapped",
        "encryption_key_wrapped,message_expiry",
    ] {
        assert!(
            check_critical_options(&with_wrapped(Some(marker))).is_err(),
            "{marker} must be refused"
        );
    }
    let mut stored = with_wrapped(Some("encryption_key_wrapped"));
    stored.insert(
        HeaderKey::from(OptionKey::EncryptionKeyWrapped),
        OptionValue::derived(HeaderValue::try_from([2u8; 78].as_slice()).unwrap()),
    );
    assert!(check_critical_options(&stored).is_err());
    let mut topic = ResourceOptions::new();
    topic.insert(
        HeaderKey::from(OptionKey::SegmentSize),
        OptionValue::derived(HeaderValue::from(DEFAULT_SEGMENT_SIZE)),
    );
    assert_eq!(check_critical_options(&topic), Ok(()));
    assert_eq!(
        critical_keys_marker(&[OptionKey::EncryptionKeyWrapped])
            .unwrap()
            .as_bytes(),
        b"encryption_key_wrapped"
    );
}

#[test]
fn given_admitted_stream_key_when_debugging_should_redact_it() {
    let key = HeaderValue::try_from([7u8; 32].as_slice()).unwrap();
    let admitted = admit(
        OptionsScope::Stream,
        OptionOperation::Create,
        &block(&[(OptionKey::EncryptionKey, key)]),
        &[],
        &OptionAdmissionContext::default(),
    )
    .expect("a 32-byte key is admitted");
    let rendered = format!("{admitted:?}");
    assert!(!rendered.contains("7, 7"), "{rendered}");
    assert!(rendered.contains("<redacted>"), "{rendered}");
}

#[test]
fn given_invalid_requests_when_admitting_should_report_categories_in_order() {
    let context = OptionAdmissionContext::default();
    let set_and_reset = admit(
        OptionsScope::Topic,
        OptionOperation::Update,
        &block(&[(OptionKey::MessageExpiry, HeaderValue::from(9u64))]),
        &[OptionKey::MessageExpiry.to_string()],
        &context,
    );
    assert_eq!(set_and_reset, Err(IggyError::InvalidCommand));
    assert_eq!(
        admit(
            OptionsScope::Topic,
            OptionOperation::Update,
            &WireOptions::empty(),
            &[],
            &context
        ),
        Err(IggyError::InvalidCommand)
    );
    assert_eq!(
        admit(
            OptionsScope::Stream,
            OptionOperation::Update,
            &block(&[(OptionKey::MessageExpiry, HeaderValue::from(9u64))]),
            &[],
            &context
        ),
        Err(IggyError::UnsupportedOptionKey(
            OptionKey::MessageExpiry.to_string()
        ))
    );
    assert_eq!(
        admit(
            OptionsScope::Stream,
            OptionOperation::Create,
            &block(&[(
                OptionKey::EncryptionKeyWrapped,
                HeaderValue::try_from([1u8; 77].as_slice()).unwrap()
            )]),
            &[],
            &context
        ),
        Err(IggyError::ReadOnlyOption(
            OptionKey::EncryptionKeyWrapped.to_string()
        ))
    );
    assert_eq!(
        admit(
            OptionsScope::Stream,
            OptionOperation::Update,
            &block(&[(
                OptionKey::EncryptionKey,
                HeaderValue::try_from([1u8; 32].as_slice()).unwrap()
            )]),
            &[],
            &context
        ),
        Err(IggyError::OptionNotUpdatable(
            OptionKey::EncryptionKey.to_string()
        ))
    );
    let created = admit(
        OptionsScope::Stream,
        OptionOperation::Create,
        &block(&[(
            OptionKey::EncryptionKey,
            HeaderValue::try_from("AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=").unwrap(),
        )]),
        &[],
        &context,
    )
    .expect("a canonical base64 stream key is admitted");
    let stored = &created.explicit[&HeaderKey::from(OptionKey::EncryptionKey)];
    assert_eq!(stored.value.kind(), HeaderKind::Raw);
    assert_eq!(stored.value.as_bytes(), (0u8..32).collect::<Vec<_>>());
}

fn entry(key: OptionKey, value: &HeaderValue) -> WireUserHeaderEntry<'_> {
    let name: &'static str = key.into();
    WireUserHeaderEntry {
        key_kind: WireHeaderKind(HeaderKind::String.as_code()),
        key: name.as_bytes(),
        value_kind: WireHeaderKind(value.kind().as_code()),
        value: value.as_bytes(),
    }
}

fn block(entries: &[(OptionKey, HeaderValue)]) -> WireOptions {
    let options: ResourceOptions = entries
        .iter()
        .map(|(key, value)| (HeaderKey::from(*key), OptionValue::explicit(value.clone())))
        .collect();
    resource_options_to_wire(&options, OptionsProvenance::All).expect("encodes")
}
