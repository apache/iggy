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

//! A server with the `fs` object store and a geo topic in the `geo_link`
//! mode on it, in the cluster that writes the topic.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use iggy::prelude::*;
use iggy_common::ClusterUid;
use iggy_object_store::{FsStore, IdentityRead, KeyLayout, StoreIdentity};
use integration::harness::{TestHarness, TestServerConfig};

use super::tiered_storage_fs::{
    STREAM, TOPIC, create_tiered_topic, create_tiered_topic_with, fs_store_envs,
};

const ORIGIN: &str = "dc-a";
/// `[tiered_storage] prefix` of a server that sets none.
const STORE_PREFIX: &str = "iggy";

/// The shadow streams of the other datacenters carry the origin of the
/// cluster that writes a topic, so a cluster without one cannot be the origin
/// of a topic that they pull.
#[tokio::test]
async fn given_a_cluster_without_an_origin_when_creating_a_geo_link_topic_should_refuse_it() {
    let store = tempfile::tempdir().expect("a directory for the object store");
    let mut harness = server_with_fs_store(store.path(), None);
    harness.start().await.expect("the server boots");
    let client = harness.tcp_root_client().await.expect("tcp root client");
    let stream = Identifier::named(STREAM).expect("stream identifier");
    client
        .create_stream(STREAM, &StreamCreateOptions::default())
        .await
        .expect("create stream");
    // Once the cluster takes a tiered topic, only the origin is missing.
    create_tiered_topic(&client, &stream).await;

    let refused = client
        .create_topic(&stream, "linked", &geo_link_options())
        .await
        .expect_err("a cluster without an origin took a geo_link topic");

    assert!(
        matches!(refused, IggyError::InvalidConfiguration),
        "{refused}"
    );
}

#[tokio::test]
async fn given_a_geo_link_topic_when_created_should_report_a_tiered_persisted_topic_and_refuse_what_the_mode_fixes()
 {
    let store = tempfile::tempdir().expect("a directory for the object store");
    let mut harness = server_with_fs_store(store.path(), Some(ORIGIN));
    harness.start().await.expect("the server boots");
    let tcp = harness.tcp_root_client().await.expect("tcp root client");
    let http = harness.http_root_client().await.expect("http root client");
    let stream = Identifier::named(STREAM).expect("stream identifier");
    let topic = Identifier::named(TOPIC).expect("topic identifier");
    tcp.create_stream(STREAM, &StreamCreateOptions::default())
        .await
        .expect("create stream");

    create_tiered_topic_with(&tcp, &stream, &geo_link_options()).await;

    for (transport, client) in [("tcp", &tcp), ("http", &http)] {
        let details = client
            .get_topic(&stream, &topic)
            .await
            .expect("get topic")
            .expect("the topic exists");
        let resolved = details.resolved_options();
        assert_eq!(resolved.topic_type, TopicType::Geo, "{transport}");
        assert_eq!(resolved.geo_mode, Some(GeoMode::GeoLink), "{transport}");
        assert!(resolved.tiered_storage, "{transport}");
        assert!(resolved.runtime.tiered_storage, "{transport}");
        assert!(!resolved.runtime.places_batches, "{transport}");
        assert_eq!(
            resolved.partition_resize_policy,
            PartitionResizePolicy::Fixed,
            "{transport}"
        );
        assert_eq!(
            resolved.runtime.durability,
            Durability::Persisted,
            "{transport}"
        );
        assert_eq!(
            resolved.runtime.consumer_offset_durability,
            Durability::Persisted,
            "{transport}"
        );
        // `TopicCreateOptions` sends `replicated` and no `tiered_storage`,
        // so the mode stored all three.
        for key in [
            OptionKey::TieredStorage,
            OptionKey::Durability,
            OptionKey::ConsumerOffsetDurability,
        ] {
            let stored = details
                .options
                .get(&HeaderKey::from(key))
                .unwrap_or_else(|| panic!("{key} is not stored, over {transport}"));
            assert!(!stored.explicit, "{key} over {transport}");
        }
    }

    let untiered = tcp
        .create_topic(
            &stream,
            "untiered",
            &TopicCreateOptions {
                tiered_storage: Some(false),
                ..geo_link_options()
            },
        )
        .await
        .expect_err("a geo_link topic without tiered storage was created");
    assert!(
        matches!(untiered, IggyError::InvalidOptionValue(_)),
        "{untiered}"
    );
    tcp.create_topic(
        &stream,
        "tiered-by-name",
        &TopicCreateOptions {
            tiered_storage: Some(true),
            ..geo_link_options()
        },
    )
    .await
    .expect("a geo_link topic that names the tiered storage it has anyway");
    let geo_tiered = tcp
        .create_topic(
            &stream,
            "geo-tiered",
            &TopicCreateOptions {
                geo_mode: Some(GeoMode::GeoTiered),
                ..geo_link_options()
            },
        )
        .await
        .expect_err("the geo_tiered mode was accepted");
    assert!(
        matches!(geo_tiered, IggyError::FeatureUnavailable),
        "{geo_tiered}"
    );
}

/// A cluster that dials another one checks this answer against the peer it
/// was configured with, so every transport and every start of a node must
/// give the same one, and the id must be the one the cluster wrote into its
/// bucket.
#[tokio::test]
async fn given_a_server_when_asked_for_its_identity_should_name_its_origin_and_the_uid_of_its_bucket()
 {
    let store = tempfile::tempdir().expect("a directory for the object store");
    let mut harness = server_with_fs_store(store.path(), Some(ORIGIN));
    harness.start().await.expect("the server boots");
    let tcp = harness.tcp_root_client().await.expect("tcp root client");
    let http = harness.http_root_client().await.expect("http root client");
    let stream = Identifier::named(STREAM).expect("stream identifier");
    tcp.create_stream(STREAM, &StreamCreateOptions::default())
        .await
        .expect("create stream");
    // The cluster takes the topic once it claimed its bucket.
    create_tiered_topic_with(&tcp, &stream, &geo_link_options()).await;

    let identity = tcp
        .get_cluster_identity()
        .await
        .expect("the identity over tcp");

    assert_eq!(identity.geo_origin.as_deref(), Some(ORIGIN));
    assert!(!identity.name.is_empty());
    let claimed = claimed_cluster_uid(store.path().to_owned())
        .await
        .expect("the cluster claimed its bucket");
    assert_eq!(identity.cluster_uid, Some(ClusterUid::from(claimed)));
    assert_eq!(
        http.get_cluster_identity()
            .await
            .expect("the identity over http"),
        identity
    );

    drop((tcp, http));
    harness.restart_server().await.expect("the server restarts");
    let tcp = harness.tcp_root_client().await.expect("tcp root client");
    assert_eq!(
        tcp.get_cluster_identity()
            .await
            .expect("the identity after a restart"),
        identity
    );
}

/// A server that tiers to the `fs` store at `store`, in the cluster `origin`
/// when it names one.
fn server_with_fs_store(store: &Path, origin: Option<&str>) -> TestHarness {
    let mut extra_envs: HashMap<String, String> = fs_store_envs(store);
    if let Some(origin) = origin {
        extra_envs.insert("IGGY_GEO_ORIGIN".to_owned(), origin.to_owned());
    }
    TestHarness::builder()
        .server(TestServerConfig::builder().extra_envs(extra_envs).build())
        .build()
        .expect("the harness")
}

fn geo_link_options() -> TopicCreateOptions {
    TopicCreateOptions {
        partitions_count: Some(1),
        topic_type: Some(TopicType::Geo),
        geo_mode: Some(GeoMode::GeoLink),
        ..TopicCreateOptions::default()
    }
}

/// The `cluster_uid` in the identity object of the store, read through the
/// provider on a compio runtime, as the provider does not run on the
/// harness's.
async fn claimed_cluster_uid(store: PathBuf) -> Option<u128> {
    tokio::task::spawn_blocking(move || {
        compio::runtime::Runtime::new()
            .expect("a compio runtime")
            .block_on(async {
                let layout = KeyLayout::new(STORE_PREFIX).expect("a key layout");
                match StoreIdentity::read(&FsStore::new(&store), &layout).await {
                    Ok(IdentityRead::Found(identity)) => Some(identity.cluster_uid),
                    Ok(IdentityRead::Missing) => None,
                    read => panic!("the identity object of the store: {read:?}"),
                }
            })
    })
    .await
    .expect("the read does not panic")
}
