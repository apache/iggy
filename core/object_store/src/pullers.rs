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

//! The records of the peers that pulled a `geo_link` topic over a link.
//!
//! A peer pulls a `geo_link` topic on its own link settings: the origin
//! needs none for it, and nothing else in the origin's store names it. A
//! recovery of the origin from its store must still learn what the shadow
//! of each such peer holds, so the origin's metadata primary records every
//! peer whose `__link_<origin>` group the topic holds. A record is an empty
//! object under [`KeyLayout::puller_key`]: its key is all it says. It stays
//! until the topic incarnation is deleted.

use crate::error::ObjectStoreError;
use crate::layout::{KeyLayout, TopicKey};
use crate::store::{ListRequest, ObjectStore, PutBody, PutOptions};

/// Record that the peer `origin` pulled the topic incarnation `key`. A
/// record that is there already is written again, with the same empty body.
///
/// # Errors
/// The store's error for the put.
pub async fn record_puller<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    key: &TopicKey,
    origin: &str,
) -> Result<(), ObjectStoreError> {
    let options = PutOptions {
        crc32c: Some(crc32c::crc32c(&[])),
        ..PutOptions::default()
    };
    store
        .put(
            &layout.puller_key(key, origin),
            PutBody::from_bytes(Vec::new()),
            &options,
        )
        .await
        .map(drop)
}

/// The origins of the peers that the store records as pullers of the topic
/// incarnation `key`, in key order.
///
/// # Errors
/// The store's error for the page that failed.
pub async fn list_pullers<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    key: &TopicKey,
) -> Result<Vec<String>, ObjectStoreError> {
    Ok(
        list_records(store, layout, &layout.topic_pullers_prefix(key))
            .await?
            .into_iter()
            .filter(|(topic, _)| topic == key)
            .map(|(_, origin)| origin)
            .collect(),
    )
}

/// Every topic incarnation and peer that the store records a puller of, in
/// key order, with one listing for all topics.
///
/// # Errors
/// The store's error for the page that failed.
pub async fn list_every_puller<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
) -> Result<Vec<(TopicKey, String)>, ObjectStoreError> {
    list_records(store, layout, &layout.pullers_prefix()).await
}

/// The records under `listing_prefix`. Only a key that `layout` builds for
/// a record names a puller.
async fn list_records<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    listing_prefix: &str,
) -> Result<Vec<(TopicKey, String)>, ObjectStoreError> {
    let mut records = Vec::new();
    let mut continuation: Option<String> = None;
    loop {
        let request = ListRequest::new(listing_prefix);
        let request = continuation
            .as_deref()
            .map_or(request, |continuation| request.after(continuation));
        let page = store.list(&request).await?;
        records.extend(
            page.objects
                .iter()
                .filter_map(|object| layout.parse_puller_key(&object.key)),
        );
        continuation = page.next;
        if continuation.is_none() {
            return Ok(records);
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::executor::block_on;

    use super::*;
    use crate::memory::MemoryStore;

    const TOPIC: TopicKey = TopicKey {
        stream_id: 1,
        topic_id: 2,
        created_revision: 30,
    };

    #[test]
    fn given_recorded_pullers_when_listed_should_name_each_once_for_its_topic_only() {
        block_on(async {
            let store = MemoryStore::new();
            let layout = KeyLayout::new("iggy").unwrap();
            let other_topic = TopicKey {
                created_revision: 31,
                ..TOPIC
            };
            for origin in ["dc-c", "dc-b", "dc-c"] {
                record_puller(&store, &layout, &TOPIC, origin)
                    .await
                    .unwrap();
            }
            record_puller(&store, &layout, &other_topic, "dc-d")
                .await
                .unwrap();
            let stray = format!("{}dc-e/x", layout.topic_pullers_prefix(&TOPIC));
            let _: crate::PutOutcome = store
                .put(
                    &stray,
                    PutBody::from_bytes(Vec::new()),
                    &PutOptions::default(),
                )
                .await
                .unwrap();

            assert_eq!(
                list_pullers(&store, &layout, &TOPIC).await.unwrap(),
                vec!["dc-b".to_owned(), "dc-c".to_owned()]
            );
            assert_eq!(
                list_pullers(&store, &layout, &other_topic).await.unwrap(),
                vec!["dc-d".to_owned()]
            );
            assert_eq!(
                list_every_puller(&store, &layout).await.unwrap(),
                vec![
                    (TOPIC, "dc-b".to_owned()),
                    (TOPIC, "dc-c".to_owned()),
                    (other_topic, "dc-d".to_owned()),
                ]
            );
        });
    }
}
