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

//! The `geo_link` topics of a peer as its link lists them, in the form of
//! the topic objects that the peer's store holds, so the shadow topic pass
//! plans both routes alike, see [`crate::shadow_topics`].
//!
//! A listing pages the peer's streams with `GetStreams`, reads the topics of
//! each stream with `GetStream`, and reads the incarnation of each
//! `geo_link` topic it has not seen at that creation time off the topic's
//! first partition. One partition is enough: every partition of a geo topic
//! shares one incarnation, and its first partition is never deleted. A page
//! of one also fits a reply however many partitions the topic has, which
//! `GetTopic` does not.
//!
//! The peer lists only what the link's user may read, so a topic can drop
//! out of a listing because a grant was revoked. A listing therefore reads
//! the first partition once more for each incarnation of a shadow topic that
//! it lacks: only a topic that the peer no longer has, or has in another
//! incarnation, is gone. One that the user may not read, or not list, stays
//! as it is. Streams whose names start with the shadow prefix are the peer's
//! own shadow streams, which are never adopted again.
//!
//! What a listing finds counts only when the link held the session that the
//! identity check ran in from its first call to its last.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use futures::future::LocalBoxFuture;
use iggy_binary_protocol::codes::{GET_PARTITIONS_CODE, GET_STREAM_CODE, GET_STREAMS_CODE};
use iggy_binary_protocol::primitives::page::{MAX_PAGE_LIMIT, WirePageCursor, WirePageQuery};
use iggy_binary_protocol::requests::partitions::GetPartitionsRequest;
use iggy_binary_protocol::requests::streams::get_stream::GetStreamRequest;
use iggy_binary_protocol::requests::streams::get_streams::GetStreamsRequest;
use iggy_binary_protocol::responses::page::PageResponse;
use iggy_binary_protocol::responses::streams::StreamResponse;
use iggy_binary_protocol::responses::streams::get_stream::{GetStreamResponse, TopicResponse};
use iggy_binary_protocol::responses::topics::get_topic::PartitionResponse;
use iggy_binary_protocol::{WireDecode, WireError, WireIdentifier};
use iggy_common::wire_conversions::resource_options_from_wire_split;
use iggy_common::{
    CompressionAlgorithm, GeoMode, IggyError, IggyExpiry, MaxTopicSize, TopicCreateOptions,
};
use iggy_object_store::{TopicCompression, TopicGeoMode, TopicKey, TopicObject, TopicState};
use metadata::stm::shadow::is_shadow_stream_name;
use peer_link::{LinkError, PeerLink};
use shard::peer_links::{LinkUnusable, PeerLinks};

/// What one listing of a peer over its link found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LinkListing {
    /// The cluster that the link proved to reach.
    pub cluster_uid: u128,
    /// The clusters whose stores that cluster took back in an origin
    /// recovery.
    pub predecessors: Vec<u128>,
    /// The live `geo_link` topics of the peer.
    pub topics: Vec<TopicObject>,
    /// The incarnations that the caller knew of and that the peer no longer
    /// has.
    pub gone: Vec<TopicKey>,
    /// The incarnations that the caller knew of, that the listing does not
    /// show, and that the peer still has or that the link's user may not
    /// read: the user lost a grant. They are neither present nor gone.
    pub unlisted: Vec<TopicKey>,
}

/// Why a listing found nothing to plan from.
#[derive(Debug, Clone, thiserror::Error)]
pub enum LinkListError {
    #[error(transparent)]
    Unusable(#[from] LinkUnusable),
    #[error(transparent)]
    Link(#[from] LinkError),
    #[error("the link started another session during the listing")]
    SessionChanged,
}

/// What the listings of one cluster learned that the next listing builds on.
#[derive(Debug, Clone, Default)]
pub struct Incarnations {
    cluster_uid: u128,
    /// The incarnation of each topic by its ids, with the creation time it
    /// was read at. A topic created again has another creation time.
    known: BTreeMap<(u32, u32), (u64, u64)>,
    /// The newest metadata op that a partition was read at. Every later read
    /// asks for at least that op, so a node that lags cannot answer with the
    /// topics of before.
    observed_op: u64,
}

impl Incarnations {
    /// Forget what another cluster told.
    fn enter(&mut self, cluster_uid: u128) {
        if self.cluster_uid != cluster_uid {
            *self = Self {
                cluster_uid,
                ..Self::default()
            };
        }
    }

    async fn first_partition(
        &mut self,
        catalog: &impl PeerCatalog,
        stream_id: u32,
        topic_id: u32,
    ) -> Result<Option<PartitionResponse>, LinkError> {
        let first = catalog
            .first_partition(stream_id, topic_id, self.observed_op)
            .await?;
        if let Some(first) = &first {
            self.observed_op = self.observed_op.max(first.context.metadata_op);
        }
        Ok(first)
    }

    fn keep<'a>(
        &mut self,
        stream_id: u32,
        topic: &'a TopicResponse,
        revision: u64,
        read: &mut StreamIncarnations<'a>,
    ) {
        let _: Option<(u64, u64)> = self
            .known
            .insert((stream_id, topic.id), (topic.created_at, revision));
        read.found.push((topic, revision));
    }
}

/// The reads a listing makes of the peer, each from metadata no older than
/// its `minimum_metadata_op`.
pub trait PeerCatalog {
    fn streams(
        &self,
        cursor: Option<WirePageCursor>,
        minimum_metadata_op: u64,
    ) -> LocalBoxFuture<'_, Result<PageResponse<StreamResponse>, LinkError>>;

    /// The stream and its topics. `None` when the peer has no such stream.
    fn stream(
        &self,
        stream_id: u32,
        minimum_metadata_op: u64,
    ) -> LocalBoxFuture<'_, Result<Option<GetStreamResponse>, LinkError>>;

    /// The first partition of a topic. `None` when the peer has no such
    /// stream or topic, or the topic has no partition.
    fn first_partition(
        &self,
        stream_id: u32,
        topic_id: u32,
        minimum_metadata_op: u64,
    ) -> LocalBoxFuture<'_, Result<Option<PartitionResponse>, LinkError>>;
}

impl PeerCatalog for PeerLink {
    fn streams(
        &self,
        cursor: Option<WirePageCursor>,
        minimum_metadata_op: u64,
    ) -> LocalBoxFuture<'_, Result<PageResponse<StreamResponse>, LinkError>> {
        let request = GetStreamsRequest {
            page: WirePageQuery {
                limit: MAX_PAGE_LIMIT,
                cursor,
                ..WirePageQuery::default()
            },
        };
        Box::pin(async move {
            self.call_at(GET_STREAMS_CODE, &request, minimum_metadata_op)
                .await
        })
    }

    fn stream(
        &self,
        stream_id: u32,
        minimum_metadata_op: u64,
    ) -> LocalBoxFuture<'_, Result<Option<GetStreamResponse>, LinkError>> {
        let request = GetStreamRequest {
            stream_id: WireIdentifier::numeric(stream_id),
        };
        Box::pin(async move {
            self.call_at::<_, Maybe<GetStreamResponse>>(
                GET_STREAM_CODE,
                &request,
                minimum_metadata_op,
            )
            .await
            .map(|found| found.0)
        })
    }

    fn first_partition(
        &self,
        stream_id: u32,
        topic_id: u32,
        minimum_metadata_op: u64,
    ) -> LocalBoxFuture<'_, Result<Option<PartitionResponse>, LinkError>> {
        let request = GetPartitionsRequest {
            stream_id: WireIdentifier::numeric(stream_id),
            topic_id: WireIdentifier::numeric(topic_id),
            page: WirePageQuery {
                limit: 1,
                ..WirePageQuery::default()
            },
        };
        Box::pin(async move {
            match self
                .call_at::<_, PageResponse<PartitionResponse>>(
                    GET_PARTITIONS_CODE,
                    &request,
                    minimum_metadata_op,
                )
                .await
            {
                Ok(page) => Ok(page.items.into_iter().next()),
                Err(LinkError::Rejected(
                    IggyError::StreamIdNotFound(_) | IggyError::TopicIdNotFound(..),
                )) => Ok(None),
                Err(error) => Err(error),
            }
        })
    }
}

/// A read whose empty reply says that the resource does not exist.
struct Maybe<T>(Option<T>);

impl<T: WireDecode> WireDecode for Maybe<T> {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        if buf.is_empty() {
            return Ok((Self(None), 0));
        }
        T::decode(buf).map(|(found, consumed)| (Self(Some(found)), consumed))
    }
}

/// List the `geo_link` topics of the peer `origin` through this shard's
/// link, once the cluster it reaches proved to be the peer. `known` are the
/// incarnations of the shadow topics that committed metadata holds of the
/// peer's `geo_link` topics. `now` stamps the objects, in microseconds since
/// the Unix epoch.
///
/// # Errors
/// [`LinkListError`] when the link cannot be used, a read fails, or the link
/// changed its session meanwhile. A failure of the link is reported to the
/// registry.
pub async fn list_peer(
    links: &PeerLinks,
    origin: &str,
    known: &BTreeSet<TopicKey>,
    incarnations: &mut Incarnations,
    now: u64,
) -> Result<LinkListing, LinkListError> {
    let verified = links.verified(origin).await?;
    let mut listing = list(
        verified.link(),
        origin,
        verified.cluster_uid(),
        known,
        incarnations,
        now,
    )
    .await
    .inspect_err(|error| links.note_failure(origin, error))?;
    if !verified.is_current() {
        return Err(LinkListError::SessionChanged);
    }
    listing.predecessors = verified.predecessors().to_vec();
    Ok(listing)
}

/// List the `geo_link` topics of the peer `origin`, whose cluster is
/// `cluster_uid`, through `catalog`.
///
/// # Errors
/// The first [`LinkError`] of a read, but for a refused permission to read
/// a `known` topic or a topic the peer refuses to read alone, which count as
/// unlisted.
pub async fn list(
    catalog: &impl PeerCatalog,
    origin: &str,
    cluster_uid: u128,
    known: &BTreeSet<TopicKey>,
    incarnations: &mut Incarnations,
    now: u64,
) -> Result<LinkListing, LinkError> {
    let mut listing = LinkListing {
        cluster_uid,
        ..LinkListing::default()
    };
    incarnations.enter(cluster_uid);
    let mut seen_topics = BTreeSet::new();
    let mut unreadable = BTreeSet::new();
    let mut cursor = None;
    loop {
        let page = catalog.streams(cursor, incarnations.observed_op).await?;
        for stream in page.items {
            if stream.topics_count == 0 || is_shadow_stream_name(stream.name.as_str()) {
                continue;
            }
            let Some(details) = catalog.stream(stream.id, incarnations.observed_op).await? else {
                continue;
            };
            let read = read_incarnations(catalog, incarnations, &details).await?;
            unreadable.extend(
                read.unreadable
                    .iter()
                    .map(|topic_id| (stream.id, *topic_id)),
            );
            for (topic, revision) in read.found {
                let _: bool = seen_topics.insert((stream.id, topic.id));
                if let Some(object) =
                    topic_object(origin, cluster_uid, &details.stream, topic, revision, now)
                {
                    listing.topics.push(object);
                }
            }
        }
        // A cursor that does not move would page forever.
        match page.next {
            Some(next) if Some(next) != cursor => cursor = Some(next),
            _ => break,
        }
    }
    let listed: BTreeSet<TopicKey> = listing.topics.iter().map(|object| object.key).collect();
    for key in known.iter().filter(|key| !listed.contains(key)) {
        let (Ok(stream_id), Ok(topic_id)) =
            (u32::try_from(key.stream_id), u32::try_from(key.topic_id))
        else {
            listing.gone.push(*key);
            continue;
        };
        if unreadable.contains(&(stream_id, topic_id)) {
            listing.unlisted.push(*key);
            continue;
        }
        if seen_topics.contains(&(stream_id, topic_id)) {
            // Listed in another incarnation.
            listing.gone.push(*key);
            continue;
        }
        match incarnations
            .first_partition(catalog, stream_id, topic_id)
            .await
        {
            Ok(Some(first)) if first.context.incarnation == key.created_revision => {
                listing.unlisted.push(*key);
            }
            Ok(_) => listing.gone.push(*key),
            Err(LinkError::Permission(_)) => listing.unlisted.push(*key),
            Err(error) => return Err(error),
        }
    }
    Ok(listing)
}

/// The `geo_link` topics of one stream, as far as the peer told their
/// incarnations. A topic that another one replaced meanwhile or that has no
/// partition yet is in neither list.
#[derive(Default)]
struct StreamIncarnations<'a> {
    found: Vec<(&'a TopicResponse, u64)>,
    /// The ids of the topics whose reads the peer refused, or answered from
    /// metadata that does not hold the topic. They say nothing until the next
    /// listing.
    unreadable: Vec<u32>,
}

/// The incarnation of each `geo_link` topic of `stream`, from `incarnations`
/// while its creation time stays the same, else from its first partition. A
/// refused read of one topic leaves the others readable.
///
/// The peer reuses the ids of a deleted topic, so the partition can belong
/// to another topic than the one `GetStream` listed. A create stamps the
/// topic and its partitions alike, so equal times prove that it does not. A
/// later partition is that of a topic created again, or of one created empty
/// that grew since, and only reading the stream once more tells them apart.
/// One such read settles all of them.
async fn read_incarnations<'a>(
    catalog: &impl PeerCatalog,
    incarnations: &mut Incarnations,
    stream: &'a GetStreamResponse,
) -> Result<StreamIncarnations<'a>, LinkError> {
    let stream_id = stream.stream.id;
    let mut read = StreamIncarnations::default();
    let mut unconfirmed = Vec::new();
    for topic in &stream.topics {
        if topic.partitions_count == 0 || geo_link_options(topic).is_none() {
            continue;
        }
        if let Some((created_at, revision)) = incarnations.known.get(&(stream_id, topic.id))
            && *created_at == topic.created_at
        {
            read.found.push((topic, *revision));
            continue;
        }
        let first = match incarnations
            .first_partition(catalog, stream_id, topic.id)
            .await
        {
            Ok(Some(first)) => first,
            Ok(None) | Err(LinkError::Rejected(_)) => {
                read.unreadable.push(topic.id);
                continue;
            }
            Err(error) => return Err(error),
        };
        let revision = first.context.incarnation;
        match first.created_at.cmp(&topic.created_at) {
            Ordering::Less => read.unreadable.push(topic.id),
            Ordering::Equal => incarnations.keep(stream_id, topic, revision, &mut read),
            Ordering::Greater => unconfirmed.push((topic, revision)),
        }
    }
    if unconfirmed.is_empty() {
        return Ok(read);
    }
    // From metadata at least as new as each partition, a topic that is still
    // there was there when its partition was read.
    let current: BTreeMap<u32, u64> =
        match catalog.stream(stream_id, incarnations.observed_op).await {
            Ok(found) => found
                .into_iter()
                .flat_map(|found| found.topics)
                .map(|topic| (topic.id, topic.created_at))
                .collect(),
            Err(LinkError::Rejected(_)) => {
                read.unreadable
                    .extend(unconfirmed.iter().map(|(topic, _)| topic.id));
                return Ok(read);
            }
            Err(error) => return Err(error),
        };
    for (topic, revision) in unconfirmed {
        if current.get(&topic.id) == Some(&topic.created_at) {
            incarnations.keep(stream_id, topic, revision, &mut read);
        }
    }
    Ok(read)
}

/// The options of `topic` when it is a `geo_link` topic.
fn geo_link_options(topic: &TopicResponse) -> Option<TopicCreateOptions> {
    let options = resource_options_from_wire_split(&topic.options, &topic.derived_options).ok()?;
    let options = TopicCreateOptions::from_resource_options(&options);
    (options.resolved_geo_mode() == Some(GeoMode::GeoLink)).then_some(options)
}

/// The object that the peer's store would hold for the live `geo_link`
/// topic `topic` of `stream`, as the origin builds it.
fn topic_object(
    origin: &str,
    cluster_uid: u128,
    stream: &StreamResponse,
    topic: &TopicResponse,
    created_revision: u64,
    now: u64,
) -> Option<TopicObject> {
    let options = geo_link_options(topic)?;
    Some(TopicObject {
        key: TopicKey {
            stream_id: u64::from(stream.id),
            topic_id: u64::from(topic.id),
            created_revision,
        },
        origin: origin.to_owned(),
        cluster_uid,
        stream_name: stream.name.as_str().to_owned(),
        topic_name: topic.name.as_str().to_owned(),
        partition_count: topic.partitions_count,
        compression: match options.compression_algorithm.unwrap_or_default() {
            CompressionAlgorithm::None => TopicCompression::None,
            CompressionAlgorithm::Gzip => TopicCompression::Gzip,
        },
        // Only a reader of the peer's store bounds its reads with it, and a
        // linked shadow topic reads nothing there.
        max_message_size: 0,
        message_expiry: match options.message_expiry {
            Some(IggyExpiry::ExpireDuration(expiry)) => expiry.as_micros(),
            Some(IggyExpiry::ServerDefault | IggyExpiry::NeverExpire) | None => u64::MAX,
        },
        max_topic_size: match options.max_topic_size {
            Some(MaxTopicSize::Custom(size)) => size.as_bytes_u64(),
            Some(MaxTopicSize::ServerDefault | MaxTopicSize::Unlimited) | None => u64::MAX,
        },
        geo_mode: TopicGeoMode::GeoLink,
        created_at: topic.created_at,
        published_at: now,
        state: TopicState::Live,
        tombstone_grace: 0,
        read_cache_size: options.read_cache.size.map(|size| size.as_bytes_u64()),
        read_ahead: options
            .read_cache
            .read_ahead
            .map(|bytes| bytes.as_bytes_u64()),
    })
}

#[cfg(test)]
#[expect(
    clippy::shadow_unrelated,
    unused_results,
    reason = "test code reuses names or discards results it does not assert on"
)]
mod tests;
