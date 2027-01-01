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
    clippy::shadow_unrelated,
    unused_results,
    reason = "tests inspect the final state and stop at the first broken assumption"
)]
use super::*;
use iggy::prelude::PolledMessages as RustPolledMessages;
use iggy::prelude::{
    Checkpoint as RustCheckpoint, HeaderKey, HeaderValue, IggyTimestamp, OptionValue,
    ResourceOptions,
};
use iggy_binary_protocol::requests::system::{ResourceTarget, UpdateResourceRequest};
use iggy_binary_protocol::requests::topics::CreateTopicRequest;
use iggy_binary_protocol::responses::streams::GetStreamResponse;
use iggy_binary_protocol::responses::topics::GetTopicResponse;
use iggy_binary_protocol::{WireDecode, WireEncode, WireName};
use iggy_common::create_topic::CreateTopic;
use iggy_common::wire_conversions::{identifier_to_wire, resource_options_from_wire};
use iggy_common::{
    ClusterUid, DEFAULT_PARTITIONS_COUNT, OptionInputMap, OptionInputValue,
    ReaderStamp as RustReaderStamp,
};
use serde_json::{Map, Value};

const RESOURCE_OPTIONS_FIXTURE: &str = include_str!("../../tests/fixtures/resource_options.json");

// Distinct values so a swapped field fails the comparison.
const CONTEXT: RustPartitionContext = RustPartitionContext {
    incarnation: 3,
    owner_generation: 5,
    metadata_op: 7,
};
const PARTITION: u32 = 2;
const STAMP: RustReaderStamp = RustReaderStamp {
    reader: 11,
    generation: 13,
};

fn message_at(offset: u64) -> RustIggyMessage {
    let mut message = RustIggyMessage::builder()
        .payload(Bytes::from_static(b"payload"))
        .build()
        .expect("message builds");
    message.header.offset = offset;
    message
}

fn fields(context: &ffi::PartitionContext) -> (u64, u64, u64) {
    (
        context.incarnation,
        context.owner_generation,
        context.metadata_op,
    )
}

fn topic_partition(members: Vec<u8>, in_sync_members: Vec<u8>) -> RustPartition {
    RustPartition {
        id: 1,
        created_at: IggyTimestamp::from(11),
        segments_count: 1,
        current_offset: 2,
        size: RustIggyByteSize::from(13),
        messages_count: 3,
        context: CONTEXT,
        members,
        in_sync_members,
    }
}

#[test]
fn given_optional_bridge_fields_when_converting_should_preserve_presence() {
    let unnamed = RustStreamUpdateOptions::try_from(ffi::StreamUpdateOptions {
        has_name: false,
        name: "ignored".to_owned(),
        reset: vec!["name".to_owned()],
        raw_reset: Vec::new(),
        raw_options: Vec::new(),
    })
    .expect("stream update");
    assert_eq!(
        unnamed,
        RustStreamUpdateOptions {
            reset: BTreeSet::from([OptionKey::Name]),
            ..RustStreamUpdateOptions::default()
        }
    );
    let empty_name = RustStreamUpdateOptions::try_from(ffi::StreamUpdateOptions {
        has_name: true,
        name: String::new(),
        reset: Vec::new(),
        raw_reset: Vec::new(),
        raw_options: Vec::new(),
    })
    .expect("stream update");
    assert_eq!(empty_name.name, Some(String::new()));

    let topic = RustTopicUpdateOptions::try_from(ffi::TopicUpdateOptions {
        has_name: false,
        name: "ignored".to_owned(),
        has_message_expiry: false,
        message_expiry_kind: "duration".to_owned(),
        message_expiry_value: 5,
        has_max_topic_size: false,
        max_topic_size: "unlimited".to_owned(),
        has_tiered_storage: false,
        tiered_storage: true,
        has_local_retention_age: false,
        local_retention_age_kind: "duration".to_owned(),
        local_retention_age_value: 5,
        has_local_retention_size: false,
        local_retention_size: "unlimited".to_owned(),
        has_geo_mode: false,
        geo_mode: String::new(),
        geo_durations: ffi::GeoTopicDurations {
            fresh_upload_interval_micros: 5,
            ..ffi::GeoTopicDurations::default()
        },
        read_cache: ffi::TopicReadCache {
            read_ahead: 5,
            ..ffi::TopicReadCache::default()
        },
        reset: vec!["max_topic_size".to_owned()],
        raw_reset: Vec::new(),
        raw_options: Vec::new(),
    })
    .expect("topic update");
    assert_eq!(
        topic,
        RustTopicUpdateOptions {
            reset: BTreeSet::from([OptionKey::MaxTopicSize]),
            ..RustTopicUpdateOptions::default()
        }
    );

    let user = RustUserUpdateOptions::try_from(ffi::UserUpdateOptions {
        has_username: false,
        username: "ignored".to_owned(),
        has_status: true,
        status: ffi::UserStatus::Inactive,
        reset: Vec::new(),
        raw_reset: Vec::new(),
        raw_options: Vec::new(),
    })
    .expect("user update");
    assert_eq!(
        user,
        RustUserUpdateOptions {
            status: Some(RustUserStatus::Inactive),
            ..RustUserUpdateOptions::default()
        }
    );
    assert!(
        RustUserUpdateOptions::try_from(ffi::UserUpdateOptions {
            has_username: false,
            username: String::new(),
            has_status: false,
            status: ffi::UserStatus { repr: 0 },
            reset: vec!["not_a_catalog_key".to_owned()],
            raw_reset: Vec::new(),
            raw_options: Vec::new(),
        })
        .is_err()
    );

    assert_encryption_key_presence();
}

fn assert_encryption_key_presence() {
    let key: Vec<u8> = (0..32).collect();
    let keyless = ffi::StreamCreateOptions {
        has_encryption_key: false,
        encryption_key: key.clone(),
        has_encryption_key_base64: false,
        encryption_key_base64: String::new(),
        raw_options: Vec::new(),
    };
    assert_eq!(keyless.encryption_key(), Ok(None));
    let keyed = ffi::StreamCreateOptions {
        has_encryption_key: true,
        ..keyless
    };
    assert_eq!(
        keyed
            .encryption_key()
            .map(|key| key.map(|key| key.fingerprint())),
        Ok(Some("8441e38538cbfa57".to_owned()))
    );
    let short = ffi::StreamCreateOptions {
        encryption_key: key[..31].to_vec(),
        ..keyed
    };
    assert_eq!(short.encryption_key(), Err(IggyError::InvalidEncryptionKey));
}

#[test]
fn given_raw_reset_names_when_converting_should_leave_them_to_the_server() {
    let topic = RustTopicUpdateOptions::try_from(ffi::TopicUpdateOptions {
        has_name: false,
        name: String::new(),
        has_message_expiry: false,
        message_expiry_kind: String::new(),
        message_expiry_value: 0,
        has_max_topic_size: false,
        max_topic_size: String::new(),
        has_tiered_storage: false,
        tiered_storage: false,
        has_local_retention_age: false,
        local_retention_age_kind: String::new(),
        local_retention_age_value: 0,
        has_local_retention_size: false,
        local_retention_size: String::new(),
        has_geo_mode: false,
        geo_mode: String::new(),
        geo_durations: ffi::GeoTopicDurations::default(),
        read_cache: ffi::TopicReadCache::default(),
        reset: vec!["max_topic_size".to_owned()],
        raw_reset: vec!["future_key".to_owned()],
        raw_options: Vec::new(),
    })
    .expect("topic update");
    assert_eq!(
        topic,
        RustTopicUpdateOptions {
            reset: BTreeSet::from([OptionKey::MaxTopicSize]),
            raw_reset: BTreeSet::from(["future_key".to_owned()]),
            ..RustTopicUpdateOptions::default()
        }
    );
}

#[test]
fn given_tiering_fields_when_converting_topic_update_should_carry_them() {
    let update = |age_kind: &str, size: &str| ffi::TopicUpdateOptions {
        has_name: false,
        name: String::new(),
        has_message_expiry: false,
        message_expiry_kind: String::new(),
        message_expiry_value: 0,
        has_max_topic_size: false,
        max_topic_size: String::new(),
        has_tiered_storage: true,
        tiered_storage: true,
        has_local_retention_age: true,
        local_retention_age_kind: age_kind.to_owned(),
        local_retention_age_value: 1_800_000_000,
        has_local_retention_size: true,
        local_retention_size: size.to_owned(),
        has_geo_mode: false,
        geo_mode: String::new(),
        geo_durations: ffi::GeoTopicDurations::default(),
        read_cache: ffi::TopicReadCache::default(),
        reset: Vec::new(),
        raw_reset: Vec::new(),
        raw_options: Vec::new(),
    };

    assert_eq!(
        RustTopicUpdateOptions::try_from(update("duration", "unlimited")),
        Ok(RustTopicUpdateOptions {
            tiered_storage: Some(true),
            local_retention_age: Some(RustIggyExpiry::from(1_800_000_000u64)),
            local_retention_size: Some(RustMaxTopicSize::Unlimited),
            ..RustTopicUpdateOptions::default()
        })
    );
    assert_eq!(
        RustTopicUpdateOptions::try_from(update("sometimes", "unlimited")),
        Err("invalid local retention age kind 'sometimes'".to_owned())
    );
    assert!(
        RustTopicUpdateOptions::try_from(update("duration", "plenty"))
            .is_err_and(|error| error.starts_with("invalid local retention size 'plenty'"))
    );
}

#[test]
fn given_raw_entry_outside_codec_bounds_when_converting_should_keep_the_sdk_error_category() {
    let entry = |key: &str, value: &str| ffi::HeaderEntry {
        key: ffi::HeaderField {
            kind: RustHeaderKind::String.as_code(),
            value: key.as_bytes().to_vec(),
        },
        value: ffi::HeaderField {
            kind: RustHeaderKind::String.as_code(),
            value: value.as_bytes().to_vec(),
        },
    };
    let patch = |raw_options: Vec<ffi::HeaderEntry>| {
        RustStreamUpdateOptions::try_from(ffi::StreamUpdateOptions {
            has_name: false,
            name: String::new(),
            reset: Vec::new(),
            raw_reset: Vec::new(),
            raw_options,
        })
        .map(|options| options.to_patch().map(|_| ()))
    };
    let long_key = "k".repeat(256);

    assert!(matches!(
        patch(vec![entry("future_key", "")]),
        Ok(Err(IggyError::InvalidOptionValue(_)))
    ));
    assert!(matches!(
        patch(vec![entry(&long_key, "value")]),
        Ok(Err(IggyError::UnsupportedOptionKey(_)))
    ));
}

#[test]
fn given_stream_projection_when_converting_should_split_provenance() {
    let mut options = ResourceOptions::new();
    options.insert(
        HeaderKey::from(OptionKey::EncryptionKeySource),
        OptionValue::derived(HeaderValue::from_str("none").expect("source")),
    );
    let stream = ffi::StreamDetails::from(RustStreamDetails {
        id: 1,
        created_at: IggyTimestamp::from(2),
        name: "plain".to_owned(),
        size: RustIggyByteSize::from(0),
        messages_count: 0,
        topics_count: 0,
        topics: Vec::new(),
        options,
    });

    assert!(stream.options.is_empty());
    assert_eq!(stream.derived_options.len(), 1);
    assert!(stream.has_encryption_key_source);
    assert!(stream.encryption_key_source == ffi::StreamEncryptionSource::None);
    assert!(!stream.has_encryption_key_fingerprint);
    assert_eq!(
        stream.encryption_kek_fingerprints,
        [] as [std::string::String; 0]
    );
    assert!(!stream.has_shadow_origin);
}

#[test]
fn given_stream_response_vectors_when_bridging_should_carry_shadow_origin_only_on_a_shadow_stream()
{
    for vector in fixture_vectors("stream_responses") {
        let bytes = decode_hex(&vector["response_hex"]);
        let (response, _) = GetStreamResponse::decode(&bytes).expect("stream decodes");
        let details = RustStreamDetails::try_from(response).expect("stream converts");
        let stream = ffi::StreamDetails::from(details);
        let expected = vector["expected"]["shadow_origin"].as_str();

        assert_eq!(
            stream.has_shadow_origin,
            expected.is_some(),
            "{}",
            vector["case"]
        );
        assert_eq!(stream.shadow_origin, expected.unwrap_or_default());
    }
}

#[test]
fn given_shadow_stream_summary_when_bridging_should_carry_its_origin() {
    let mut options = ResourceOptions::new();
    options.insert(
        HeaderKey::from(OptionKey::ShadowOrigin),
        OptionValue::derived(HeaderValue::from_str("dc-a").expect("origin")),
    );
    let stream = ffi::Stream::from(RustStream {
        id: 4,
        created_at: IggyTimestamp::from(2),
        name: "__shadow_dc-a_orders".to_owned(),
        size: RustIggyByteSize::from(0),
        messages_count: 0,
        topics_count: 0,
        options,
    });

    assert!(stream.has_shadow_origin);
    assert_eq!(stream.shadow_origin, "dc-a");
    assert_eq!(stream.derived_options.len(), 1);
}

#[test]
fn given_topic_response_vectors_when_bridging_should_match_type_mode_geo_durations_and_read_cache()
{
    let mut geo_topics = 0;
    let mut read_cache_topics = 0;
    for vector in fixture_vectors("topic_responses") {
        let case = &vector["case"];
        let bytes = decode_hex(&vector["response_hex"]);
        let (response, _) = GetTopicResponse::decode(&bytes).expect("topic decodes");
        let details = RustTopicDetails::try_from(response).expect("topic converts");
        let topic = ffi::TopicDetails::from(details);
        let expected = &vector["expected"];
        let geo = expected["options"]["topic_type"]["value"].as_str() == Some("geo");

        let topic_type = if geo {
            ffi::TopicType::Geo
        } else {
            ffi::TopicType::Normal
        };
        assert!(topic.topic_type == topic_type, "{case}");
        assert_eq!(topic.has_geo_mode, geo, "{case}");
        for (key, micros) in bridged_geo_durations(&topic.geo_durations) {
            assert_eq!(micros, decimal(&expected[key]), "{case} {key}");
        }
        for (key, bytes) in bridged_read_cache(&topic.read_cache) {
            assert_eq!(bytes, decimal(&expected[key]), "{case} {key}");
        }
        geo_topics += usize::from(geo);
        read_cache_topics += usize::from(topic.read_cache != ffi::TopicReadCache::default());
    }
    assert_eq!(geo_topics, 1, "one response vector reads a geo topic");
    assert_eq!(
        read_cache_topics, 1,
        "one response vector reads a topic that sets its read cache"
    );
}

#[test]
fn given_geo_topic_options_when_bridging_should_carry_topic_type_and_geo_mode() {
    for (mode, bridged_mode) in [
        (RustGeoMode::GeoTiered, ffi::GeoMode::GeoTiered),
        (RustGeoMode::GeoLink, ffi::GeoMode::GeoLink),
    ] {
        let options: ResourceOptions = [
            (
                OptionKey::TopicType,
                HeaderValue::from_str(RustTopicType::Geo.as_ref()).expect("type"),
            ),
            (
                OptionKey::GeoMode,
                HeaderValue::from_str(mode.as_ref()).expect("mode"),
            ),
            (OptionKey::PositionsResumeTimeout, HeaderValue::from(0u64)),
            (OptionKey::ReadCacheSize, HeaderValue::from(0u64)),
        ]
        .into_iter()
        .map(|(key, value)| (HeaderKey::from(key), OptionValue::explicit(value)))
        .collect();
        let topic = ffi::Topic::from(RustTopic {
            id: 1,
            created_at: IggyTimestamp::from(2),
            name: "orders".to_owned(),
            size: RustIggyByteSize::from(0),
            messages_count: 0,
            partitions_count: 1,
            options: options.clone(),
        });
        let details = ffi::TopicDetails::from(RustTopicDetails {
            id: 1,
            created_at: IggyTimestamp::from(2),
            name: "orders".to_owned(),
            size: RustIggyByteSize::from(0),
            messages_count: 0,
            partitions_count: 0,
            partitions: Vec::new(),
            options,
        });
        let zero_resume_timeout = ffi::GeoTopicDurations {
            has_positions_resume_timeout: true,
            ..ffi::GeoTopicDurations::default()
        };
        let zero_read_cache_size = ffi::TopicReadCache {
            has_read_cache_size: true,
            ..ffi::TopicReadCache::default()
        };

        assert!(topic.topic_type == ffi::TopicType::Geo, "{mode}");
        assert!(topic.has_geo_mode, "{mode}");
        assert!(topic.geo_mode == bridged_mode, "{mode}");
        assert_eq!(topic.geo_durations, zero_resume_timeout, "{mode}");
        assert_eq!(topic.read_cache, zero_read_cache_size, "{mode}");
        assert!(details.topic_type == ffi::TopicType::Geo, "{mode}");
        assert!(details.has_geo_mode, "{mode}");
        assert!(details.geo_mode == bridged_mode, "{mode}");
        assert_eq!(details.geo_durations, zero_resume_timeout, "{mode}");
        assert_eq!(details.read_cache, zero_read_cache_size, "{mode}");
    }
}

#[test]
fn given_geo_mode_text_when_converting_create_options_should_select_the_mode() {
    for mode in [
        RustGeoMode::Geo,
        RustGeoMode::GeoTiered,
        RustGeoMode::GeoLink,
    ] {
        let options = RustTopicCreateOptions::try_from(ffi::TopicCreateOptions {
            has_topic_type: true,
            topic_type: RustTopicType::Geo.as_ref().to_owned(),
            has_geo_mode: true,
            geo_mode: mode.as_ref().to_owned(),
            ..ffi::TopicCreateOptions::default()
        })
        .expect("options convert");

        assert_eq!(options.topic_type, Some(RustTopicType::Geo), "{mode}");
        assert_eq!(options.geo_mode, Some(mode), "{mode}");
    }
}

#[test]
fn given_cluster_identity_when_bridging_should_split_the_uid_into_its_halves() {
    let cluster_uid = ClusterUid::from((7u128 << 64) | 9);
    let identity = ffi::ClusterIdentity::from(RustClusterIdentity {
        name: "iggy-cluster".to_owned(),
        geo_origin: Some("dc-a".to_owned()),
        cluster_uid: Some(cluster_uid),
    });

    assert_eq!(
        identity,
        ffi::ClusterIdentity {
            name: "iggy-cluster".to_owned(),
            has_geo_origin: true,
            geo_origin: "dc-a".to_owned(),
            has_cluster_uid: true,
            cluster_uid_lo: 9,
            cluster_uid_hi: 7,
        }
    );
    assert_eq!(
        format!(
            "{:016x}{:016x}",
            identity.cluster_uid_hi, identity.cluster_uid_lo
        ),
        cluster_uid.to_string()
    );
}

#[test]
fn given_cluster_identity_without_origin_or_uid_when_bridging_should_clear_both_flags() {
    let identity = ffi::ClusterIdentity::from(RustClusterIdentity {
        name: "iggy-cluster".to_owned(),
        geo_origin: None,
        cluster_uid: None,
    });

    assert_eq!(
        identity,
        ffi::ClusterIdentity {
            name: "iggy-cluster".to_owned(),
            has_geo_origin: false,
            geo_origin: String::new(),
            has_cluster_uid: false,
            cluster_uid_lo: 0,
            cluster_uid_hi: 0,
        }
    );
}

#[test]
fn given_create_topic_vectors_when_bridging_typed_options_should_match_wire_bytes_and_http_body() {
    for vector in fixture_vectors("create_topic") {
        let case = &vector["case"];
        let input = &vector["input"];
        let options = RustTopicCreateOptions::try_from(bridged_create_options(input))
            .expect("options convert");
        let stream_id = fixture_identifier(&input["stream_id"]);
        let name = input["name"].as_str().expect("name");
        let partitions_count = options.partitions_count.unwrap_or(DEFAULT_PARTITIONS_COUNT);

        let request = CreateTopicRequest {
            stream_id: identifier_to_wire(&stream_id).expect("stream id encodes"),
            partitions_count,
            name: WireName::new(name).expect("name encodes"),
            options: options.to_wire().expect("options encode"),
        };
        assert_eq!(
            request.to_bytes().as_ref(),
            decode_hex(&vector["body_hex"]).as_slice(),
            "{case}"
        );
        let posted = serde_json::to_string(&CreateTopic {
            stream_id,
            partitions_count,
            name: name.to_owned(),
            options: OptionInputMap(options.to_input_map().expect("HTTP options encode")),
        })
        .expect("HTTP body encodes");
        assert_eq!(
            Some(posted.as_str()),
            vector["http_body"].as_str(),
            "{case}"
        );
    }
}

#[test]
fn given_topic_update_vectors_when_bridging_typed_options_should_match_wire_bytes() {
    let vectors = fixture_vectors("update_resource");
    let topic_vectors: Vec<&Value> = vectors
        .iter()
        .filter(|vector| vector["scope"] == "topic")
        .collect();
    for case in ["topic_set_geo_durations", "topic_set_read_cache"] {
        assert!(
            topic_vectors.iter().any(|vector| vector["case"] == case),
            "{case}"
        );
    }
    for vector in topic_vectors {
        let case = &vector["case"];
        let target = &vector["target"];
        let options = RustTopicUpdateOptions::try_from(bridged_update_options(&vector["input"]))
            .expect("options convert");
        let patch = options.to_patch().expect("patch encodes");

        let request = UpdateResourceRequest {
            target: ResourceTarget::Topic {
                stream_id: identifier_to_wire(&fixture_identifier(&target["stream_id"]))
                    .expect("stream id encodes"),
                topic_id: identifier_to_wire(&fixture_identifier(&target["topic_id"]))
                    .expect("topic id encodes"),
            },
            reset: patch.reset,
            options: patch.set,
        };
        assert_eq!(
            request.to_bytes().as_ref(),
            decode_hex(&vector["body_hex"]).as_slice(),
            "{case}"
        );
    }
}

#[test]
fn given_geo_durations_and_read_cache_updates_when_bridging_should_put_them_as_numbers_over_http() {
    for case in ["topic_set_geo_durations", "topic_set_read_cache"] {
        let vector = fixture_vectors("update_resource")
            .into_iter()
            .find(|vector| vector["case"] == case)
            .expect("update vector");
        let input = vector["input"].as_object().expect("update input");
        let options = RustTopicUpdateOptions::try_from(bridged_update_options(&vector["input"]))
            .expect("options convert");

        let body = serde_json::to_value(options.to_update_body().expect("HTTP body encodes"))
            .expect("HTTP body serializes");
        let numbers: Map<String, Value> = input
            .iter()
            .map(|(key, number)| (key.clone(), Value::from(decimal(number).expect("number"))))
            .collect();
        assert_eq!(body, Value::Object(numbers), "{case}");
    }
}

#[test]
fn given_zero_and_unset_geo_durations_when_bridging_should_send_zero_and_omit_unset() {
    let durations = ffi::GeoTopicDurations {
        has_positions_resume_timeout: true,
        positions_resume_timeout_micros: 0,
        // Without its flag, a value beside it is not a setting.
        tombstone_grace_micros: 3_600_000_000,
        ..ffi::GeoTopicDurations::default()
    };
    let create = RustTopicCreateOptions::try_from(ffi::TopicCreateOptions {
        has_topic_type: true,
        topic_type: "geo".to_owned(),
        geo_durations: durations,
        ..ffi::TopicCreateOptions::default()
    })
    .expect("create options convert");
    let update = RustTopicUpdateOptions::try_from(ffi::TopicUpdateOptions {
        geo_durations: durations,
        ..ffi::TopicUpdateOptions::default()
    })
    .expect("update options convert");
    let zero_resume_timeout = RustGeoTopicDurations {
        positions_resume_timeout: Some(RustIggyDuration::from(0u64)),
        ..RustGeoTopicDurations::default()
    };
    assert_eq!(create.geo_durations, zero_resume_timeout);
    assert_eq!(update.geo_durations, zero_resume_timeout);

    let created = create.to_wire().expect("create encodes");
    let patched = update.to_patch().expect("update encodes").set;
    for sent in [&created, &patched] {
        let sent = resource_options_from_wire(sent, true).expect("options decode");
        for key in RustGeoTopicDurations::KEYS {
            let value = sent
                .get(&HeaderKey::from(key))
                .map(|option| option.value.as_uint64().expect("micros"));
            let expected = (key == OptionKey::PositionsResumeTimeout).then_some(0);
            assert_eq!(value, expected, "{key}");
        }
    }
    let posted = create.to_input_map().expect("HTTP options encode");
    assert!(matches!(
        posted.get("positions_resume_timeout"),
        Some(OptionInputValue::U64(0))
    ));
    assert!(!posted.contains_key("tombstone_grace"));
}

#[test]
fn given_geo_mode_update_when_bridging_should_send_the_mode_and_refuse_a_reset() {
    let update = |geo_mode: &str| {
        RustTopicUpdateOptions::try_from(ffi::TopicUpdateOptions {
            has_geo_mode: true,
            geo_mode: geo_mode.to_owned(),
            ..ffi::TopicUpdateOptions::default()
        })
    };

    let switched = update("geo_tiered").expect("update options convert");
    assert_eq!(switched.geo_mode, Some(RustGeoMode::GeoTiered));
    let patched = switched.to_patch().expect("update encodes").set;
    let sent = resource_options_from_wire(&patched, true).expect("options decode");
    assert_eq!(sent.len(), 1);
    let mode = sent
        .get(&HeaderKey::from(OptionKey::GeoMode))
        .map(|option| option.value.as_str().expect("string mode").to_owned());
    assert_eq!(mode.as_deref(), Some("geo_tiered"));
    assert!(update("tiered").is_err_and(|error| error.starts_with("invalid geo mode 'tiered'")));

    let reset = RustTopicUpdateOptions::try_from(ffi::TopicUpdateOptions {
        reset: vec!["geo_mode".to_owned()],
        ..ffi::TopicUpdateOptions::default()
    })
    .expect("update options convert")
    .to_patch()
    .expect_err("a mode cannot be reset");
    assert_eq!(reset, IggyError::OptionNotResettable("geo_mode".to_owned()));
}

#[test]
fn given_zero_and_unset_read_cache_when_bridging_should_send_zero_and_omit_unset() {
    let read_cache = ffi::TopicReadCache {
        has_read_ahead: true,
        read_ahead: 0,
        // Without its flag, a value beside it is not a setting.
        read_cache_size: 16_777_216,
        ..ffi::TopicReadCache::default()
    };
    let create = RustTopicCreateOptions::try_from(ffi::TopicCreateOptions {
        read_cache,
        ..ffi::TopicCreateOptions::default()
    })
    .expect("create options convert");
    let update = RustTopicUpdateOptions::try_from(ffi::TopicUpdateOptions {
        read_cache,
        ..ffi::TopicUpdateOptions::default()
    })
    .expect("update options convert");
    let zero_read_ahead = RustTopicReadCache {
        read_ahead: Some(RustIggyByteSize::from(0u64)),
        ..RustTopicReadCache::default()
    };
    assert_eq!(create.read_cache, zero_read_ahead);
    assert_eq!(update.read_cache, zero_read_ahead);

    let created = create.to_wire().expect("create encodes");
    let patched = update.to_patch().expect("update encodes").set;
    for sent in [&created, &patched] {
        let sent = resource_options_from_wire(sent, true).expect("options decode");
        for key in RustTopicReadCache::KEYS {
            let value = sent
                .get(&HeaderKey::from(key))
                .map(|option| option.value.as_uint64().expect("bytes"));
            let expected = (key == OptionKey::ReadAhead).then_some(0);
            assert_eq!(value, expected, "{key}");
        }
    }
    let posted = create.to_input_map().expect("HTTP options encode");
    assert!(matches!(
        posted.get("read_ahead"),
        Some(OptionInputValue::U64(0))
    ));
    assert!(!posted.contains_key("read_cache_size"));
}

#[test]
fn given_bridged_geo_durations_when_naming_them_should_follow_catalog_order() {
    let names = bridged_geo_durations(&ffi::GeoTopicDurations::default()).map(|(key, _)| key);
    let catalog = RustGeoTopicDurations::KEYS.map(|key| key.to_string());

    assert_eq!(names.as_slice(), catalog.as_slice());
}

#[test]
fn given_bridged_read_cache_when_naming_it_should_follow_catalog_order() {
    let names = bridged_read_cache(&ffi::TopicReadCache::default()).map(|(key, _)| key);
    let catalog = RustTopicReadCache::KEYS.map(|key| key.to_string());

    assert_eq!(names.as_slice(), catalog.as_slice());
}

/// Each duration the bridge carries, by its catalog key: the value only
/// when its flag says the topic sets it.
fn bridged_geo_durations(durations: &ffi::GeoTopicDurations) -> [(&'static str, Option<u64>); 6] {
    [
        (
            "fresh_upload_interval",
            durations
                .has_fresh_upload_interval
                .then_some(durations.fresh_upload_interval_micros),
        ),
        (
            "consumer_offset_upload_interval",
            durations
                .has_consumer_offset_upload_interval
                .then_some(durations.consumer_offset_upload_interval_micros),
        ),
        (
            "positions_publish_interval",
            durations
                .has_positions_publish_interval
                .then_some(durations.positions_publish_interval_micros),
        ),
        (
            "tombstone_grace",
            durations
                .has_tombstone_grace
                .then_some(durations.tombstone_grace_micros),
        ),
        (
            "positions_resume_timeout",
            durations
                .has_positions_resume_timeout
                .then_some(durations.positions_resume_timeout_micros),
        ),
        (
            "long_term_rewrite_max_interval",
            durations
                .has_long_term_rewrite_max_interval
                .then_some(durations.long_term_rewrite_max_interval_micros),
        ),
    ]
}

/// Each read cache setting the bridge carries, by its catalog key: the
/// bytes only when its flag says the topic sets it.
fn bridged_read_cache(read_cache: &ffi::TopicReadCache) -> [(&'static str, Option<u64>); 2] {
    [
        (
            "read_cache_size",
            read_cache
                .has_read_cache_size
                .then_some(read_cache.read_cache_size),
        ),
        (
            "read_ahead",
            read_cache.has_read_ahead.then_some(read_cache.read_ahead),
        ),
    ]
}

/// Set the read cache setting that `key` names, as its C++ setter does.
/// False when `key` names no read cache setting.
fn set_read_cache(read_cache: &mut ffi::TopicReadCache, key: &str, bytes: u64) -> bool {
    let (has_value, value) = match key {
        "read_cache_size" => (
            &mut read_cache.has_read_cache_size,
            &mut read_cache.read_cache_size,
        ),
        "read_ahead" => (&mut read_cache.has_read_ahead, &mut read_cache.read_ahead),
        _ => return false,
    };
    *has_value = true;
    *value = bytes;
    true
}

/// Set the duration that `key` names, as its C++ setter does. False when
/// `key` names no duration.
fn set_geo_duration(durations: &mut ffi::GeoTopicDurations, key: &str, micros: u64) -> bool {
    let (has_value, value) = match key {
        "fresh_upload_interval" => (
            &mut durations.has_fresh_upload_interval,
            &mut durations.fresh_upload_interval_micros,
        ),
        "consumer_offset_upload_interval" => (
            &mut durations.has_consumer_offset_upload_interval,
            &mut durations.consumer_offset_upload_interval_micros,
        ),
        "positions_publish_interval" => (
            &mut durations.has_positions_publish_interval,
            &mut durations.positions_publish_interval_micros,
        ),
        "tombstone_grace" => (
            &mut durations.has_tombstone_grace,
            &mut durations.tombstone_grace_micros,
        ),
        "positions_resume_timeout" => (
            &mut durations.has_positions_resume_timeout,
            &mut durations.positions_resume_timeout_micros,
        ),
        "long_term_rewrite_max_interval" => (
            &mut durations.has_long_term_rewrite_max_interval,
            &mut durations.long_term_rewrite_max_interval_micros,
        ),
        _ => return false,
    };
    *has_value = true;
    *value = micros;
    true
}

/// The bridge options that `IggyBlockingClient::CreateTopic` sends for
/// the typed C++ options a fixture input names.
fn bridged_create_options(input: &Value) -> ffi::TopicCreateOptions {
    let mut options = ffi::TopicCreateOptions::default();
    for (key, value) in input.as_object().expect("create input") {
        let text = || value.as_str().expect("text input").to_owned();
        match key.as_str() {
            "stream_id" | "name" => {}
            "partitions_count" => {
                options.has_partitions_count = true;
                options.partitions_count =
                    u32::try_from(value.as_u64().expect("count")).expect("count fits");
            }
            "compression_algorithm" => {
                options.has_compression_algorithm = true;
                options.compression_algorithm = text();
            }
            "message_expiry" => {
                options.has_message_expiry = true;
                options.message_expiry_kind = "duration".to_owned();
                options.message_expiry_value = decimal(value).expect("expiry");
            }
            "max_topic_size" => {
                options.has_max_topic_size = true;
                options.max_topic_size = text();
            }
            "segment_size" => {
                options.has_segment_size = true;
                options.segment_size = decimal(value).expect("segment size");
            }
            "durability" => {
                options.has_durability = true;
                options.durability = text();
            }
            "consumer_offset_durability" => {
                options.has_consumer_offset_durability = true;
                options.consumer_offset_durability = text();
            }
            "topic_type" => {
                options.has_topic_type = true;
                options.topic_type = text();
            }
            key => {
                let number = decimal(value).expect("decimal input");
                assert!(
                    set_geo_duration(&mut options.geo_durations, key, number)
                        || set_read_cache(&mut options.read_cache, key, number),
                    "unmapped create input {key}"
                );
            }
        }
    }
    options
}

/// The bridge options that `IggyBlockingClient::UpdateTopic` sends for
/// the typed C++ options a fixture input names.
fn bridged_update_options(input: &Value) -> ffi::TopicUpdateOptions {
    let mut options = ffi::TopicUpdateOptions::default();
    for (key, value) in input.as_object().expect("update input") {
        match key.as_str() {
            "name" => {
                options.has_name = true;
                options.name = value.as_str().expect("name").to_owned();
            }
            "message_expiry" => {
                options.has_message_expiry = true;
                options.message_expiry_kind = "duration".to_owned();
                options.message_expiry_value = decimal(value).expect("expiry");
            }
            "max_topic_size" => {
                options.has_max_topic_size = true;
                options.max_topic_size = value.as_str().expect("size").to_owned();
            }
            "reset" => {
                options.reset = value
                    .as_array()
                    .expect("reset names")
                    .iter()
                    .map(|name| name.as_str().expect("reset name").to_owned())
                    .collect();
            }
            key => {
                let number = decimal(value).expect("decimal input");
                assert!(
                    set_geo_duration(&mut options.geo_durations, key, number)
                        || set_read_cache(&mut options.read_cache, key, number),
                    "unmapped update input {key}"
                );
            }
        }
    }
    options
}

/// A numeric fixture identifier as `Identifier::Numeric`, a text one as
/// `Identifier::String`.
fn fixture_identifier(value: &Value) -> RustIdentifier {
    value.as_u64().map_or_else(
        || {
            RustIdentifier::named(value.as_str().expect("identifier text"))
                .expect("named identifier")
        },
        |id| {
            RustIdentifier::numeric(u32::try_from(id).expect("id fits"))
                .expect("numeric identifier")
        },
    )
}

/// A decimal string of the fixture, `None` when the key is absent.
fn decimal(value: &Value) -> Option<u64> {
    value
        .as_str()
        .map(|text| text.parse().expect("decimal string"))
}

fn fixture_vectors(section: &str) -> Vec<Value> {
    let fixture: Value = serde_json::from_str(RESOURCE_OPTIONS_FIXTURE).expect("fixture parses");
    fixture[section].as_array().expect("vector list").clone()
}

fn decode_hex(text: &Value) -> Vec<u8> {
    let text = text.as_str().expect("hex text");
    (0..text.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&text[index..index + 2], 16).expect("hex byte"))
        .collect()
}

#[test]
fn should_reject_zero_message_expiry_duration() {
    assert_eq!(
        parse_message_expiry("duration", 0).err().as_deref(),
        Some("message expiry duration must be greater than zero")
    );
}

#[test]
fn should_keep_every_partition_context_field_across_the_bridge() {
    let bridged = ffi::PartitionContext::from(CONTEXT);

    assert_eq!(fields(&bridged), (3, 5, 7));
}

#[test]
fn should_keep_every_consumer_offset_field_across_the_bridge() {
    let bridged = ffi::ConsumerOffsetInfo::from(RustConsumerOffsetInfo {
        partition_id: 2,
        current_offset: 9,
        stored_offset: 4,
    });

    assert_eq!(
        (
            bridged.partition_id,
            bridged.current_offset,
            bridged.stored_offset
        ),
        (2, 9, 4)
    );
}

#[test]
fn should_keep_the_partition_context_of_a_topic_partition() {
    let partition = topic_partition(Vec::new(), Vec::new());

    assert_eq!(fields(&ffi::Partition::from(partition).context), (3, 5, 7));
}

#[test]
fn given_topic_partition_with_members_when_bridged_should_keep_members_and_in_sync_members() {
    let partition = topic_partition(vec![1, 3, 4], vec![1, 4]);

    let bridged = ffi::Partition::from(partition);

    assert_eq!(bridged.members, [1, 3, 4]);
    assert_eq!(bridged.in_sync_members, [1, 4]);
}

#[test]
fn should_keep_the_partition_context_of_polled_messages() {
    let polled = RustPolledMessages::new(CONTEXT, PARTITION, 8, 1, vec![message_at(7)]);

    let bridged = crate::messages::PolledBatch::new(polled);

    assert!(bridged.is_present());
    assert_eq!(bridged.partition_id(), PARTITION);
    assert_eq!(bridged.current_offset(), 8);
    assert_eq!(bridged.len(), 1);
    assert_eq!(bridged.message_header(0).offset, 7);
    assert_eq!(
        bridged.checkpoint().map(|checkpoint| checkpoint.0),
        Ok(RustCheckpoint::new(PARTITION, 7, CONTEXT)),
        "A batch of poll_messages belongs to no reader"
    );
    assert_eq!(bridged.continuation().0.context(), Some(CONTEXT));
}

#[test]
fn given_reader_batch_when_bridged_should_keep_its_checkpoints_and_continuation() {
    let mut polled =
        RustPolledMessages::new(CONTEXT, PARTITION, 9, 2, vec![message_at(7), message_at(8)]);
    polled.set_stamp(STAMP);
    let last = polled.checkpoint();
    let first = polled.checkpoint_at(0);
    let continuation = polled.continuation();
    assert_eq!(last.and_then(|checkpoint| checkpoint.stamp()), Some(STAMP));

    let bridged = crate::messages::PolledBatch::new(polled);

    assert_eq!(
        bridged.checkpoint().map(|checkpoint| checkpoint.0).ok(),
        last
    );
    assert_eq!(
        bridged.checkpoint_at(0).map(|checkpoint| checkpoint.0).ok(),
        first
    );
    assert!(bridged.checkpoint_at(2).is_err());
    assert_eq!(bridged.continuation().0, continuation);
}

#[test]
fn given_bridged_batch_when_taking_checkpoints_should_keep_delivered_positions() {
    let mut polled =
        RustPolledMessages::new(CONTEXT, PARTITION, 9, 2, vec![message_at(7), message_at(8)]);
    polled.set_stamp(STAMP);
    let last = polled.checkpoint();
    let first = polled.checkpoint_at(0);
    let bridged = crate::messages::PolledBatch::new(polled);

    assert_eq!(
        bridged.checkpoint().map(|checkpoint| checkpoint.0).ok(),
        last
    );
    assert_eq!(
        bridged.checkpoint_at(0).map(|checkpoint| checkpoint.0).ok(),
        first
    );
    assert_eq!(
        bridged.checkpoint_at(1).map(|checkpoint| checkpoint.0).ok(),
        last
    );
    assert!(bridged.checkpoint_at(2).is_err());
}

#[test]
fn given_empty_batch_when_bridged_should_continue_from_the_start_of_its_request() {
    for start in [
        RustPollingStrategy::offset(4),
        RustPollingStrategy::timestamp(IggyTimestamp::from(5)),
        RustPollingStrategy::first(),
        RustPollingStrategy::last(),
        RustPollingStrategy::next(),
    ] {
        let mut polled = RustPolledMessages::new(CONTEXT, PARTITION, 0, 0, Vec::new());
        polled.set_request_start(&start);
        let continuation = polled.continuation();

        let bridged = crate::messages::PolledBatch::new(polled);

        assert!(bridged.checkpoint().is_err(), "{start}");
        assert_eq!(bridged.continuation().0, continuation, "{start}");
    }
}

#[test]
fn should_convert_each_kind_to_a_strategy_without_partition_or_context() {
    for (kind, expected) in [
        ("offset", RustPollingStrategy::offset(9)),
        (
            "timestamp",
            RustPollingStrategy::timestamp(IggyTimestamp::from(9)),
        ),
        ("first", RustPollingStrategy::first()),
        ("last", RustPollingStrategy::last()),
        ("next", RustPollingStrategy::next()),
    ] {
        let strategy = RustPollingStrategy::try_from(ffi::PollingStrategy {
            kind: kind.to_owned(),
            value: 9,
        });

        assert_eq!(strategy, Ok(expected), "{kind}");
    }
}

#[test]
fn should_reject_an_unknown_polling_strategy() {
    let strategy = ffi::PollingStrategy {
        kind: "latest".to_owned(),
        value: 0,
    };

    assert_eq!(
        RustPollingStrategy::try_from(strategy).err().as_deref(),
        Some("invalid polling strategy: latest")
    );
}

#[test]
fn given_each_commit_policy_when_bridged_should_keep_every_poll_option() {
    let auto = RustAutoCommit {
        interval: RustNonZeroIggyDuration::new(Duration::from_micros(9)).ok(),
        every: NonZeroU32::new(11).map(RustCommitEvery::Messages),
        after: RustCommitAfter::Marked,
    };
    for commit in [
        RustCommitPolicy::Manual,
        RustCommitPolicy::OnRead,
        RustCommitPolicy::Auto(auto),
        RustCommitPolicy::Auto(RustAutoCommit {
            interval: None,
            every: Some(RustCommitEvery::Batch),
            after: RustCommitAfter::Delivery,
        }),
        RustCommitPolicy::Auto(RustAutoCommit {
            every: None,
            ..RustAutoCommit::default()
        }),
    ] {
        let options = RustPollOptions {
            count: 3,
            max_wait: RustIggyDuration::from(5),
            min_count: 2,
            max_bytes: 7,
            commit,
        };

        assert_eq!(
            RustPollOptions::try_from(ffi::PollOptions::from(options)),
            Ok(options),
            "{commit:?}"
        );
    }
}

#[test]
fn given_default_options_when_switched_to_auto_should_take_the_auto_commit_defaults() {
    let mut options = ffi::PollOptions::from(RustPollOptions::default());

    options.commit = ffi::CommitPolicy::Auto;

    assert_eq!(
        RustPollOptions::try_from(options).map(|options| options.commit),
        Ok(RustCommitPolicy::Auto(RustAutoCommit::default()))
    );
}

#[test]
fn given_invalid_commit_settings_when_bridged_should_refuse_them() {
    let auto = ffi::PollOptions {
        commit: ffi::CommitPolicy::Auto,
        ..ffi::PollOptions::from(RustPollOptions::default())
    };
    let cases = [
        (
            ffi::PollOptions {
                commit: ffi::CommitPolicy { repr: 3 },
                ..ffi::PollOptions::from(RustPollOptions::default())
            },
            "invalid commit policy",
        ),
        (
            ffi::PollOptions {
                auto_interval_micros: 0,
                ..auto
            },
            "the auto commit interval must not be zero",
        ),
        (
            ffi::PollOptions {
                auto_every: ffi::CommitEvery::Messages,
                auto_every_messages: 0,
                ..auto
            },
            "the auto commit message count must not be zero",
        ),
        (
            ffi::PollOptions {
                auto_every: ffi::CommitEvery { repr: 3 },
                ..auto
            },
            "invalid auto commit event",
        ),
        (
            ffi::PollOptions {
                auto_after: ffi::CommitAfter { repr: 3 },
                ..auto
            },
            "invalid auto commit point",
        ),
    ];

    for (options, expected) in cases {
        assert_eq!(
            RustPollOptions::try_from(options).err().as_deref(),
            Some(expected)
        );
    }
}

#[test]
fn given_json_record_of_unknown_kind_when_converting_should_keep_names_and_the_whole_object() {
    let json = r#"{"op":5,"ordinal":1,"checksum":"0000000000000000000000000000002a","timestamp":7,"group":"future_group","kind":"future_kind","extra":true}"#;
    let record: MetadataChangeRecord = serde_json::from_str(json).expect("record parses");

    let converted = ffi::MetadataChangeRecord::from(record);

    assert!(converted.form == ffi::MetadataChangeForm::UnknownJson);
    assert_eq!(
        (converted.group_name.as_str(), converted.kind_name.as_str()),
        ("future_group", "future_kind")
    );
    assert_eq!((converted.op, converted.ordinal), (5, 1));
    assert_eq!((converted.checksum_lo, converted.checksum_hi), (42, 0));
    assert!(!converted.has_actor_user_id);
    assert_eq!(converted.body.unknown_body, json.as_bytes());
}

#[test]
fn given_json_item_of_unknown_group_when_converting_should_keep_the_whole_object() {
    let json = r#"{"group":"future_group","count":3}"#;
    let item: MetadataCurrentItem = serde_json::from_str(json).expect("item parses");

    let converted = ffi::MetadataCurrentItem::from(item);

    assert!(converted.form == ffi::MetadataChangeForm::UnknownJson);
    assert_eq!(converted.group_name, "future_group");
    assert_eq!(converted.body.unknown_body, json.as_bytes());
}

#[test]
fn given_bridge_query_when_converting_should_map_every_start_mode_and_refuse_unknown_codes() {
    let query = |start: ffi::MetadataChangeStart, groups: Vec<u8>| ffi::MetadataChangesQuery {
        start,
        cursor: String::new(),
        page_token: String::new(),
        groups,
        has_since: false,
        since: 9,
        has_until: true,
        until: 11,
        limit: 7,
    };

    let current = MetadataChangesQuery::try_from(query(ffi::MetadataChangeStart::Current, vec![1]))
        .expect("current query");
    assert_eq!(
        current,
        MetadataChangesQuery {
            start: MetadataChangeStart::Current(None),
            groups: vec![MetadataChangeGroup::Streams],
            since: None,
            until: Some(IggyTimestamp::from(11)),
            limit: 7,
        }
    );
    assert_eq!(
        MetadataChangesQuery::try_from(query(ffi::MetadataChangeStart { repr: 4 }, Vec::new())),
        Err(IggyError::InvalidCommand)
    );
    assert_eq!(
        MetadataChangesQuery::try_from(query(ffi::MetadataChangeStart::Earliest, vec![9])),
        Err(IggyError::InvalidCommand)
    );
    assert_eq!(
        MetadataChangesQuery::try_from(query(ffi::MetadataChangeStart::After, Vec::new())),
        Err(IggyError::InvalidCommand)
    );
}

#[test]
fn given_token_with_and_without_expiry_when_converting_should_preserve_presence() {
    let expiring = ffi::PersonalAccessTokenInfo::from(RustPersonalAccessTokenInfo {
        name: "ci-bot".to_owned(),
        expiry_at: Some(IggyTimestamp::from(1_700_000_000_000_000)),
    });
    assert_eq!(expiring.name, "ci-bot");
    assert!(expiring.has_expiry);
    assert_eq!(expiring.expiry, 1_700_000_000_000_000);

    let permanent = ffi::PersonalAccessTokenInfo::from(RustPersonalAccessTokenInfo {
        name: "laptop".to_owned(),
        expiry_at: None,
    });
    assert!(!permanent.has_expiry);
    assert_eq!(permanent.expiry, 0);
}
