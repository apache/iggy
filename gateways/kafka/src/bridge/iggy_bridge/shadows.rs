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

//! The shadow topics that Iggy holds: the read-only copies of other datacenters' geo topics, which
//! Kafka clients see as `<origin>.<topic>` (`TopicMapping::resolve_name`).

use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use iggy::prelude::{
    Identifier, IggyClient, IggyError, NamedPageQuery, PageQuery, StreamClient, TopicClient,
};
use tracing::debug;

use super::with_request_timeout;
use crate::bridge::error::BridgeError;
use crate::bridge::topic_map::{SHADOW_STREAM_PREFIX, Shadows};

/// The pause between two listings of the shadows while the gateway cannot read the change log.
pub(super) const SHADOW_READ_INTERVAL: Duration = Duration::from_secs(1);

/// The shadows that name resolution reads. Empty until the change log fills it, or a listing
/// while the gateway cannot read the log.
#[derive(Debug, Default)]
pub(super) struct ShadowCatalog {
    state: RwLock<CatalogState>,
}

#[derive(Debug, Default)]
struct CatalogState {
    shadows: Option<Arc<Shadows>>,
    /// The change log filled `shadows`, so no listing replaces them.
    from_change_log: bool,
}

impl ShadowCatalog {
    /// The shadows, or `None` before the first read.
    pub(super) fn get(&self) -> Option<Arc<Shadows>> {
        self.state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .shadows
            .clone()
    }

    /// The shadows that the change log shows. They replace any listing.
    pub(super) fn show_change_log(&self, shadows: Shadows) {
        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        state.shadows = Some(Arc::new(shadows));
        state.from_change_log = true;
    }

    /// The shadows of a listing. A listing shows only what the bridge user may read, so it
    /// replaces nothing that the change log showed.
    pub(super) fn show_listing(&self, shadows: Shadows) {
        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        if !state.from_change_log {
            state.shadows = Some(Arc::new(shadows));
        }
    }

    /// The gateway no longer reads the change log, so listings replace the shadows from now on.
    pub(super) fn lose_change_log(&self) {
        self.state
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .from_change_log = false;
    }
}

/// The shadow streams that `client` may read, with their topics. Asks Iggy only for the streams
/// whose name holds the shadow prefix.
pub(super) async fn list_shadows(client: &IggyClient) -> Result<Shadows, BridgeError> {
    let mut shadows = Shadows::default();
    let mut query = NamedPageQuery {
        page: PageQuery::whole_list(),
        name: Some(SHADOW_STREAM_PREFIX.to_string()),
    };
    loop {
        let page = match with_request_timeout(client.get_streams_page(&query)).await {
            Ok(page) => page,
            // An Iggy server older than paged lists holds no shadows either.
            Err(BridgeError::Iggy(IggyError::InvalidCommand)) => return Ok(shadows),
            Err(error) => return Err(error),
        };
        for stream in &page.items {
            let Some(origin) = stream.shadow_origin() else {
                continue;
            };
            let stream_id = Identifier::named(&stream.name).map_err(BridgeError::Iggy)?;
            let topics = match with_request_timeout(client.get_topics(&stream_id)).await {
                Ok(topics) => topics,
                Err(BridgeError::Iggy(IggyError::Unauthorized)) => {
                    debug!(stream = %stream.name, "the bridge user may not read this shadow stream");
                    continue;
                }
                Err(error) => return Err(error),
            };
            shadows.insert(
                stream.name.clone(),
                origin,
                topics.into_iter().map(|topic| topic.name),
            );
        }
        match query.next(&page).map_err(BridgeError::Iggy)? {
            Some(next) => query = next,
            None => return Ok(shadows),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn of(origin: &str) -> Shadows {
        let mut shadows = Shadows::default();
        shadows.insert(
            format!("__shadow_{origin}_kafka"),
            origin.to_string(),
            ["orders".to_string()],
        );
        shadows
    }

    #[test]
    fn given_no_read_should_hold_no_shadows() {
        assert_eq!(ShadowCatalog::default().get(), None);
    }

    #[test]
    fn given_the_change_log_when_a_listing_comes_should_keep_the_change_log() {
        let catalog = ShadowCatalog::default();
        catalog.show_listing(of("dc-c"));
        catalog.show_change_log(of("dc-a"));
        catalog.show_listing(Shadows::default());

        assert_eq!(catalog.get().as_deref(), Some(&of("dc-a")));
    }

    #[test]
    fn given_a_lost_change_log_should_take_listings() {
        let catalog = ShadowCatalog::default();
        catalog.show_change_log(of("dc-a"));
        catalog.lose_change_log();
        catalog.show_listing(of("dc-b"));

        assert_eq!(catalog.get().as_deref(), Some(&of("dc-b")));
    }
}
