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

use iggy_binary_protocol::codes::{
    GET_CLUSTER_IDENTITY_CODE, GET_PARTITIONS_CODE, GET_STREAM_CODE, GET_STREAMS_CODE,
    LOGOUT_USER_CODE,
};
use iggy_binary_protocol::primitives::page::{MAX_PAGE_LIMIT, WirePageCursor, WirePageQuery};
use iggy_binary_protocol::requests::partitions::GetPartitionsRequest;
use iggy_binary_protocol::requests::streams::get_stream::GetStreamRequest;
use iggy_binary_protocol::requests::streams::get_streams::GetStreamsRequest;
use iggy_binary_protocol::requests::system::get_cluster_identity::GetClusterIdentityRequest;
use iggy_binary_protocol::requests::users::logout_user::LogoutUserRequest;
use iggy_binary_protocol::responses::page::PageResponse;
use iggy_binary_protocol::responses::streams::StreamResponse;
use iggy_binary_protocol::responses::streams::get_stream::{GetStreamResponse, TopicResponse};
use iggy_binary_protocol::responses::system::get_cluster_identity::ClusterIdentityResponse;
use iggy_binary_protocol::responses::topics::get_topic::PartitionResponse;
use iggy_binary_protocol::{WireDecode, WireError, WireIdentifier};
use iggy_common::wire_conversions::resource_options_from_wire_split;
use iggy_common::{
    CompressionAlgorithm, GeoMode, IggyError, IggyExpiry, MaxTopicSize, TopicCreateOptions,
};
use iggy_object_store::{TopicCompression, TopicGeoMode, TopicKey, TopicObject, TopicState};
use metadata::stm::shadow::is_shadow_stream_name;
use peer_link::{LinkError, PeerLink, ReplySource};
use shard::peer_links::{LinkUnusable, PeerLinks, VerifiedLink};
use tracing::debug;

/// What one listing of a peer over its link found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LinkListing {
    /// The cluster that the link proved to reach.
    pub cluster_uid: u128,
    /// The clusters whose stores that cluster took back in an origin
    /// recovery.
    pub predecessors: Vec<u128>,
    /// The highest revision that a topic which the last of these recoveries
    /// restored can have, `None` when the peer does not say.
    pub restored_revision: Option<u64>,
    /// The live `geo_link` topics of the peer.
    pub topics: Vec<TopicObject>,
    /// The ones of `topics` that tier in the peer.
    pub tiered: BTreeSet<TopicKey>,
    /// The incarnations that the caller knew of and that the peer no longer
    /// has.
    pub gone: Vec<TopicKey>,
    /// The ones of `gone` whose ids the peer gave to another topic, of any
    /// mode.
    pub reused: BTreeSet<TopicKey>,
    /// The incarnations that the caller knew of, that the listing does not
    /// show, and that the peer still has or that the link's user may not
    /// read: the user lost a grant. They are neither present nor gone. One
    /// that came from a cluster before this one is in no list.
    pub unlisted: Vec<TopicKey>,
    /// The stream and topic ids of the topics that `GetStream` listed in
    /// another mode than `geo_link`. A recovered cluster can reuse the ids
    /// and the revision of partition zero for such a topic, so a shadow at
    /// those ids holds a log that is no longer there.
    pub other_mode: BTreeSet<(u64, u64)>,
}

/// Why a listing found nothing to plan from.
#[derive(Debug, Clone, thiserror::Error)]
pub enum LinkListError {
    #[error(transparent)]
    Unusable(#[from] LinkUnusable),
    #[error(transparent)]
    Link(LinkError),
    #[error("the link started another session during the listing")]
    SessionChanged,
    /// A sign-in on the side reached another cluster than the checked one.
    #[error("a sign-in on the side reached the cluster {:?}", .0.cluster_uid)]
    OtherCluster(ClusterIdentityResponse),
}

impl From<LinkError> for LinkListError {
    fn from(error: LinkError) -> Self {
        if matches!(error, LinkError::SessionChanged) {
            Self::SessionChanged
        } else {
            Self::Link(error)
        }
    }
}

/// What committed metadata holds of the `geo_link` topics of a peer.
#[derive(Debug, Clone, Default)]
pub struct KnownShadows {
    /// The incarnations that the peer still holds as far as metadata knows,
    /// each with the cluster that it came from.
    pub topics: KnownTopics,
    /// The clusters that the shadow streams of the peer came from.
    pub clusters: BTreeSet<u128>,
    /// A shadow topic waits for the proof that a recovery restored it.
    pub unproven: bool,
}

impl KnownShadows {
    /// Whether a recovery that `verified` does not name would change what
    /// the listing means: the identity is from before it ended.
    fn may_miss_a_recovery(&self, verified: &VerifiedLink) -> bool {
        let predecessors = &verified.recovery().predecessors;
        let followed = self
            .clusters
            .iter()
            .all(|uid| *uid == verified.cluster_uid() || predecessors.contains(uid));
        !followed || (self.unproven && predecessors.is_empty())
    }
}

/// What the listings of one cluster learned that the next listing builds on.
#[derive(Debug, Clone, Default)]
pub struct Incarnations {
    cluster_uid: u128,
    /// The incarnation of each topic by its ids, with the creation time it
    /// was read at. A topic created again has another creation time.
    known: BTreeMap<(u32, u32), (u64, u64)>,
    /// The newest metadata op that the peer is known to have committed. Every
    /// later read asks for at least that op, so a node that lags cannot answer
    /// with the topics of before.
    observed_op: u64,
    /// Whether [`Self::observe_committed_op`] ran for this cluster. It costs
    /// the peer a session, so it runs again only when a listing needs it.
    started: bool,
    /// The incarnations whose creation `observed_op` covers, so a read that
    /// misses one proves that the peer deleted it. A topic that a listing
    /// found is not among them: releases before 0.10.1-edge.10 can show one
    /// whose creation is newer than the op they name.
    covered: BTreeSet<TopicKey>,
    /// The newest incarnation that the peer deleted at each pair of ids. A
    /// miss names no op, so `observed_op` can be older than the delete and
    /// let a node that lags list the topic again.
    deleted: BTreeMap<(u32, u32), u64>,
    /// The listings in a row that failed with an error worth a retry.
    stalls: u32,
}

/// The failed listings in a row after which a listing checks whether the
/// peer committed less than `observed_op`.
const STALLS_BEFORE_CHECK: u32 = 3;

impl Incarnations {
    /// Count a failed listing. A cluster restored under the same id can
    /// commit less than `observed_op`, and every read that asks for it then
    /// waits until the peer catches up. After a few failures in a row, a
    /// fresh sign-in tells, and a lower op starts the reads anew.
    async fn note_stall(
        &mut self,
        catalog: &impl PeerCatalog,
        origin: &str,
    ) -> Result<(), LinkListError> {
        self.stalls += 1;
        if self.stalls < STALLS_BEFORE_CHECK {
            return Ok(());
        }
        self.stalls = 0;
        match catalog.committed_op(self.cluster_uid, origin).await {
            Ok(committed) if committed < self.observed_op => {
                *self = Self {
                    cluster_uid: self.cluster_uid,
                    ..Self::default()
                };
                Ok(())
            }
            Ok(_)
            | Err(
                LinkListError::Link(_) | LinkListError::Unusable(_) | LinkListError::SessionChanged,
            ) => Ok(()),
            Err(error @ LinkListError::OtherCluster(_)) => Err(error),
        }
    }

    /// Forget what another cluster told.
    fn enter(&mut self, cluster_uid: u128) {
        if self.cluster_uid != cluster_uid {
            *self = Self {
                cluster_uid,
                ..Self::default()
            };
        }
    }

    /// Ask the peer for an op it committed just now, which covers the creation
    /// of each of `known` and every delete so far. What the reads after this
    /// find stands, also where it goes against what earlier ones found at the
    /// ids of `conflicts`.
    async fn observe_committed_op(
        &mut self,
        catalog: &impl PeerCatalog,
        (origin, known): (&str, &KnownTopics),
        conflicts: &BTreeSet<(u32, u32)>,
    ) -> Result<(), LinkListError> {
        let committed = catalog.committed_op(self.cluster_uid, origin).await?;
        self.observed_op = self.observed_op.max(committed);
        self.started = true;
        let cluster_uid = self.cluster_uid;
        self.covered.extend(
            known
                .iter()
                .filter(|(_, source)| **source == cluster_uid)
                .map(|(key, _)| *key),
        );
        self.deleted.clear();
        for ids in conflicts {
            let _: Option<_> = self.known.remove(ids);
        }
        Ok(())
    }

    async fn first_partition<C: PeerCatalog>(
        &mut self,
        catalog: &C,
        stream_id: u32,
        topic_id: u32,
    ) -> Result<Option<FirstPartition<C::Source>>, LinkError> {
        let first = catalog
            .first_partition(stream_id, topic_id, self.observed_op)
            .await?;
        if let Some((first, _)) = &first {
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
        // A node that lags names an older revision. So does a cluster that
        // recovered its origin, for a topic it created before it restored one
        // with a higher revision.
        let ids = (stream_id, topic.id);
        let is_replaced = self
            .known
            .get(&ids)
            .is_some_and(|(_, newest)| *newest > revision);
        if is_replaced || self.is_deleted(ids, revision) {
            read.conflicts.push(topic.id);
            return;
        }
        let _: Option<(u64, u64)> = self
            .known
            .insert((stream_id, topic.id), (topic.created_at, revision));
        read.found.push((topic, revision));
    }

    /// Whether the peer deleted `revision` of the topic at `ids`, or one after
    /// it.
    fn is_deleted(&self, ids: (u32, u32), revision: u64) -> bool {
        self.deleted
            .get(&ids)
            .is_some_and(|deleted| *deleted >= revision)
    }

    /// Whether the peer deleted exactly `revision` of the topic at `ids`.
    fn deleted_exactly(&self, ids: (u32, u32), revision: u64) -> bool {
        self.deleted.get(&ids) == Some(&revision)
    }

    /// Record what `listing` proved about the topics of the peer.
    fn settle(&mut self, known: &KnownTopics, listing: &LinkListing) {
        self.covered.retain(|key| known.contains_key(key));
        for key in &listing.gone {
            let Some(ids) = wire_ids(key) else {
                continue;
            };
            let deleted = self.deleted.entry(ids).or_default();
            *deleted = key.created_revision.max(*deleted);
            if self
                .known
                .get(&ids)
                .is_some_and(|(_, revision)| *revision == key.created_revision)
            {
                let _: Option<(u64, u64)> = self.known.remove(&ids);
            }
        }
    }
}

/// The incarnations of the shadow topics that committed metadata holds of a
/// peer's `geo_link` topics, each with the cluster that it came from.
pub type KnownTopics = BTreeMap<TopicKey, u128>;

/// The stream and topic ids of `key` as a request names them. `None` for ids
/// that no peer can hold.
fn wire_ids(key: &TopicKey) -> Option<(u32, u32)> {
    Some((
        u32::try_from(key.stream_id).ok()?,
        u32::try_from(key.topic_id).ok()?,
    ))
}

/// The first partition of a topic and the node that answered for it.
type FirstPartition<S> = (PartitionResponse, S);

/// A topic as `GetStream` listed it, with its incarnation.
type ListedTopic<'a> = (&'a TopicResponse, u64);

/// The reads a listing makes of the peer, each from metadata no older than
/// its `minimum_metadata_op`.
pub trait PeerCatalog {
    /// The node that answered a read, as it was then.
    type Source: PartialEq;

    /// A metadata op that the peer, the cluster `cluster_uid` of `origin`,
    /// committed after this call started.
    ///
    /// # Errors
    /// [`LinkListError::OtherCluster`] when another cluster or origin
    /// answered, else the [`LinkError`] of the sign-in.
    async fn committed_op(&self, cluster_uid: u128, origin: &str) -> Result<u64, LinkListError>;

    async fn streams(
        &self,
        cursor: Option<WirePageCursor>,
        minimum_metadata_op: u64,
    ) -> Result<PageResponse<StreamResponse>, LinkError>;

    /// The stream and its topics. `None` when the peer has no such stream.
    async fn stream(
        &self,
        stream_id: u32,
        minimum_metadata_op: u64,
    ) -> Result<Option<GetStreamResponse>, LinkError>;

    /// [`Self::stream`] from the node that gave an earlier answer, which must
    /// not have restarted since.
    async fn stream_from(
        &self,
        source: &Self::Source,
        stream_id: u32,
    ) -> Result<Option<GetStreamResponse>, LinkError>;

    /// The first partition of a topic, with the node that answered. `None`
    /// when the peer has no such stream or topic, or the topic has no
    /// partition.
    async fn first_partition(
        &self,
        stream_id: u32,
        topic_id: u32,
        minimum_metadata_op: u64,
    ) -> Result<Option<FirstPartition<Self::Source>>, LinkError>;
}

impl PeerCatalog for PeerLink {
    type Source = ReplySource;

    /// Registering a session commits an op, which a session that the link
    /// holds for long does not. So this signs in once more, on the side, and
    /// asks the node that signed it in: a backup can sign in while the
    /// leader stalls.
    async fn committed_op(&self, cluster_uid: u128, origin: &str) -> Result<u64, LinkListError> {
        let (link, registrar) = self.connect_separate().await?;
        let session = link.session().ok_or(LinkError::ConnectionLost)?;
        let link = link.bound_to(session);
        let identity: Result<ClusterIdentityResponse, LinkError> = link
            .call_source(
                &registrar,
                GET_CLUSTER_IDENTITY_CODE,
                &GetClusterIdentityRequest,
            )
            .await;
        if let Err(error) = link.send(LOGOUT_USER_CODE, &LogoutUserRequest).await {
            debug!(%error, "a session on the peer stays until the peer expires it");
        }
        let identity = identity?;
        if identity.cluster_uid == Some(cluster_uid) && identity.geo_origin == origin {
            Ok(session.registered_op())
        } else {
            Err(LinkListError::OtherCluster(identity))
        }
    }

    async fn streams(
        &self,
        cursor: Option<WirePageCursor>,
        minimum_metadata_op: u64,
    ) -> Result<PageResponse<StreamResponse>, LinkError> {
        let request = GetStreamsRequest {
            page: WirePageQuery {
                limit: MAX_PAGE_LIMIT,
                cursor,
                ..WirePageQuery::default()
            },
        };
        self.call_at(GET_STREAMS_CODE, &request, minimum_metadata_op)
            .await
    }

    async fn stream(
        &self,
        stream_id: u32,
        minimum_metadata_op: u64,
    ) -> Result<Option<GetStreamResponse>, LinkError> {
        let request = GetStreamRequest {
            stream_id: WireIdentifier::numeric(stream_id),
        };
        self.call_at::<_, Maybe<GetStreamResponse>>(GET_STREAM_CODE, &request, minimum_metadata_op)
            .await
            .map(|found| found.0)
    }

    async fn stream_from(
        &self,
        source: &ReplySource,
        stream_id: u32,
    ) -> Result<Option<GetStreamResponse>, LinkError> {
        let request = GetStreamRequest {
            stream_id: WireIdentifier::numeric(stream_id),
        };
        self.call_source::<_, Maybe<GetStreamResponse>>(source, GET_STREAM_CODE, &request)
            .await
            .map(|found| found.0)
    }

    async fn first_partition(
        &self,
        stream_id: u32,
        topic_id: u32,
        minimum_metadata_op: u64,
    ) -> Result<Option<FirstPartition<ReplySource>>, LinkError> {
        let request = first_partition_request(stream_id, topic_id);
        match self
            .call_at_with_source::<_, PageResponse<PartitionResponse>>(
                GET_PARTITIONS_CODE,
                &request,
                minimum_metadata_op,
            )
            .await
        {
            Ok((page, source)) => Ok(page.items.into_iter().next().map(|first| (first, source))),
            Err(LinkError::Rejected(
                IggyError::StreamIdNotFound(_) | IggyError::TopicIdNotFound(..),
            )) => Ok(None),
            Err(error) => Err(error),
        }
    }
}

/// One page of one partition: `GetTopic` would read every partition of a
/// topic that can have thousands.
fn first_partition_request(stream_id: u32, topic_id: u32) -> GetPartitionsRequest {
    GetPartitionsRequest {
        stream_id: WireIdentifier::numeric(stream_id),
        topic_id: WireIdentifier::numeric(topic_id),
        page: WirePageQuery {
            limit: 1,
            ..WirePageQuery::default()
        },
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
/// link, once the cluster it reaches proved to be the peer. `known` is what
/// committed metadata holds of the peer's `geo_link` topics. `now` stamps the
/// objects, in microseconds since the Unix epoch.
///
/// # Errors
/// [`LinkListError`] when the link cannot be used, a read fails, or the link
/// changed its session meanwhile. A failure of the link is reported to the
/// registry.
pub async fn list_peer(
    links: &PeerLinks,
    origin: &str,
    known: &KnownShadows,
    incarnations: &mut Incarnations,
    now: u64,
) -> Result<LinkListing, LinkListError> {
    let mut verified = links.verified(origin).await?;
    if known.may_miss_a_recovery(&verified) {
        verified = links.check_again(origin).await?;
    }
    let recovery = verified.recovery();
    let link = verified.checked_link();
    let mut listing = list(
        &link,
        origin,
        verified.cluster_uid(),
        &known.topics,
        incarnations,
        now,
    )
    .await
    .map_err(|error| match error {
        LinkListError::Link(error) => {
            links.note_failure(origin, &error);
            LinkListError::Link(error)
        }
        // The check of the link stands no longer: the next listing checks
        // again, and a cluster it refuses counts as a mismatch.
        LinkListError::OtherCluster(identity) => links
            .admit_separate(origin, &identity)
            .map_or_else(LinkListError::Unusable, |()| LinkListError::SessionChanged),
        error @ (LinkListError::Unusable(_) | LinkListError::SessionChanged) => error,
    })?;
    // A backup that lags can meet the minimum op of every later listing and
    // never show what the leader created since.
    link.return_to_leader().await;
    if !verified.is_current() {
        return Err(LinkListError::SessionChanged);
    }
    listing.predecessors.clone_from(&recovery.predecessors);
    listing.restored_revision = recovery.restored_revision;
    Ok(listing)
}

/// Whether `recorded` holds a cluster that is neither the peer's nor one it
/// names its predecessor. A cluster names the one before it once it restored
/// a topic, which can come after the link checked its identity. A cluster
/// whose shadows are all detached or read from the store counts too, as the
/// move of its shadow streams waits for the name.
#[cfg(test)]
fn names_unknown_cluster(
    recorded: &BTreeSet<u128>,
    cluster_uid: u128,
    predecessors: &[u128],
) -> bool {
    recorded
        .iter()
        .any(|source| *source != cluster_uid && !predecessors.contains(source))
}

/// List the `geo_link` topics of the peer `origin`, whose cluster is
/// `cluster_uid`, through `catalog`.
///
/// # Errors
/// [`LinkListError::OtherCluster`] when a sign-in on the side reached
/// another cluster. Else the first [`LinkError`] of a read, but for a refused permission to read
/// a `known` topic or a topic the peer refuses to read alone, which count as
/// unlisted.
pub async fn list(
    catalog: &impl PeerCatalog,
    origin: &str,
    cluster_uid: u128,
    known: &KnownTopics,
    incarnations: &mut Incarnations,
    now: u64,
) -> Result<LinkListing, LinkListError> {
    incarnations.enter(cluster_uid);
    let mut is_fresh = !incarnations.started;
    if is_fresh {
        incarnations
            .observe_committed_op(catalog, (origin, known), &BTreeSet::new())
            .await?;
    }
    loop {
        let (listing, doubts) =
            match list_once(catalog, origin, cluster_uid, known, incarnations, now).await {
                Ok(listed) => {
                    incarnations.stalls = 0;
                    listed
                }
                Err(error) => {
                    if error.is_retryable() {
                        incarnations.note_stall(catalog, origin).await?;
                    }
                    return Err(error.into());
                }
            };
        if is_fresh || !doubts.any() {
            incarnations.settle(known, &listing);
            return Ok(listing);
        }
        incarnations
            .observe_committed_op(catalog, (origin, known), &doubts.conflicts)
            .await?;
        is_fresh = true;
    }
}

/// Why a listing may come from nodes that lag.
#[derive(Debug, Default)]
struct Doubts {
    /// It misses a topic whose creation `observed_op` may not cover.
    uncovered_miss: bool,
    /// The ids at which it goes against what earlier reads found.
    conflicts: BTreeSet<(u32, u32)>,
}

impl Doubts {
    fn any(&self) -> bool {
        self.uncovered_miss || !self.conflicts.is_empty()
    }
}

/// One pass over the streams of the peer, as [`list`].
async fn list_once(
    catalog: &impl PeerCatalog,
    origin: &str,
    cluster_uid: u128,
    known: &KnownTopics,
    incarnations: &mut Incarnations,
    now: u64,
) -> Result<(LinkListing, Doubts), LinkError> {
    let known_ids: BTreeSet<(u32, u32)> = known.keys().filter_map(wire_ids).collect();
    let mut listing = LinkListing {
        cluster_uid,
        ..LinkListing::default()
    };
    let mut doubts = Doubts::default();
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
            // The id can belong to another stream since the page was read.
            if is_shadow_stream_name(details.stream.name.as_str()) {
                continue;
            }
            let read = read_incarnations(catalog, incarnations, &details).await?;
            unreadable.extend(
                read.unreadable
                    .iter()
                    .chain(&read.conflicts)
                    .map(|topic_id| (stream.id, *topic_id)),
            );
            doubts
                .conflicts
                .extend(read.conflicts.iter().map(|topic_id| (stream.id, *topic_id)));
            listing.other_mode.extend(
                read.other_mode
                    .iter()
                    .filter(|topic_id| known_ids.contains(&(stream.id, **topic_id)))
                    .map(|topic_id| (u64::from(stream.id), u64::from(*topic_id))),
            );
            for (topic, revision) in read.found {
                let _: bool = seen_topics.insert((stream.id, topic.id));
                if let Some(options) = geo_link_options(topic) {
                    let object = topic_object(
                        origin,
                        cluster_uid,
                        &details.stream,
                        (topic, &options),
                        revision,
                        now,
                    );
                    if options.tiered_storage == Some(true) {
                        let _: bool = listing.tiered.insert(object.key);
                    }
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
    reconcile_missing(
        catalog,
        cluster_uid,
        known,
        incarnations,
        (&seen_topics, &unreadable),
        &mut listing,
        &mut doubts,
    )
    .await?;
    Ok((listing, doubts))
}

type TopicIds = BTreeSet<(u32, u32)>;

/// Classify each `known` topic that `listing.topics` omitted as gone, reused,
/// or unlisted.
async fn reconcile_missing(
    catalog: &impl PeerCatalog,
    cluster_uid: u128,
    known: &KnownTopics,
    incarnations: &mut Incarnations,
    (seen_topics, unreadable): (&TopicIds, &TopicIds),
    listing: &mut LinkListing,
    doubts: &mut Doubts,
) -> Result<(), LinkError> {
    let listed: BTreeSet<TopicKey> = listing.topics.iter().map(|object| object.key).collect();
    for (key, source) in known.iter().filter(|(key, _)| !listed.contains(key)) {
        // A recovery that still runs restores the topics of the cluster before
        // this one, so they are missing until it is done. They count once
        // metadata follows this cluster.
        if *source != cluster_uid {
            continue;
        }
        let Some((stream_id, topic_id)) = wire_ids(key) else {
            listing.gone.push(*key);
            continue;
        };
        // A node that lags can still list it, which takes no proof back. Only
        // the same revision counts: a recovered cluster reuses ids at lower
        // revisions than one it deleted.
        if incarnations.deleted_exactly((stream_id, topic_id), key.created_revision) {
            listing.gone.push(*key);
            continue;
        }
        if listing.other_mode.contains(&(key.stream_id, key.topic_id)) {
            doubts.uncovered_miss |= !incarnations.covered.contains(key);
            listing.gone.push(*key);
            let _: bool = listing.reused.insert(*key);
            continue;
        }
        if unreadable.contains(&(stream_id, topic_id)) {
            listing.unlisted.push(*key);
            continue;
        }
        if seen_topics.contains(&(stream_id, topic_id)) {
            // Listed in another incarnation.
            doubts.uncovered_miss |= !incarnations.covered.contains(key);
            listing.gone.push(*key);
            let _: bool = listing.reused.insert(*key);
            continue;
        }
        match incarnations
            .first_partition(catalog, stream_id, topic_id)
            .await
        {
            Ok(Some((first, _))) if first.context.incarnation == key.created_revision => {
                listing.unlisted.push(*key);
            }
            Ok(Some(_)) => {
                doubts.uncovered_miss |= !incarnations.covered.contains(key);
                listing.gone.push(*key);
                let _: bool = listing.reused.insert(*key);
            }
            Ok(None) => {
                doubts.uncovered_miss |= !incarnations.covered.contains(key);
                listing.gone.push(*key);
            }
            Err(LinkError::Permission(_)) => listing.unlisted.push(*key),
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

/// The `geo_link` topics of one stream, as far as the peer told their
/// incarnations. A topic that another one replaced meanwhile or that has no
/// partition yet is in neither list.
#[derive(Default)]
struct StreamIncarnations<'a> {
    found: Vec<ListedTopic<'a>>,
    /// The ids of the topics whose reads the peer refused, or answered from
    /// metadata that does not hold the topic. They say nothing until the next
    /// listing.
    unreadable: Vec<u32>,
    /// The ids of the topics whose incarnation is older than one that an
    /// earlier read found or proved deleted.
    conflicts: Vec<u32>,
    /// The ids of the topics in another mode than `geo_link`.
    other_mode: Vec<u32>,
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
/// That read goes to the node that gave the partition: releases before
/// 0.10.1-edge.10 can name an op older than the partition, so the op alone
/// does not keep out a node that still holds the topic of before. One such
/// read settles all the partitions of a node.
async fn read_incarnations<'a, C: PeerCatalog>(
    catalog: &C,
    incarnations: &mut Incarnations,
    stream: &'a GetStreamResponse,
) -> Result<StreamIncarnations<'a>, LinkError> {
    let stream_id = stream.stream.id;
    let mut read = StreamIncarnations::default();
    let mut unconfirmed: Vec<(C::Source, Vec<ListedTopic<'a>>)> = Vec::new();
    for topic in &stream.topics {
        if geo_link_options(topic).is_none() {
            read.other_mode.push(topic.id);
            continue;
        }
        if topic.partitions_count == 0 {
            continue;
        }
        if let Some((created_at, revision)) = incarnations.known.get(&(stream_id, topic.id))
            && *created_at == topic.created_at
        {
            read.found.push((topic, *revision));
            continue;
        }
        let (first, source) = match incarnations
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
            Ordering::Greater => match unconfirmed.iter_mut().find(|(asked, _)| *asked == source) {
                Some((_, topics)) => topics.push((topic, revision)),
                None => unconfirmed.push((source, vec![(topic, revision)])),
            },
        }
    }
    for (source, topics) in unconfirmed {
        let current: BTreeMap<u32, u64> = match catalog.stream_from(&source, stream_id).await {
            Ok(found) => found
                .into_iter()
                .flat_map(|found| found.topics)
                .map(|topic| (topic.id, topic.created_at))
                .collect(),
            Err(LinkError::Rejected(_) | LinkError::Transient(_) | LinkError::ConnectionLost) => {
                read.unreadable
                    .extend(topics.iter().map(|(topic, _)| topic.id));
                continue;
            }
            Err(error) => return Err(error),
        };
        for (topic, revision) in topics {
            if current.get(&topic.id) == Some(&topic.created_at) {
                incarnations.keep(stream_id, topic, revision, &mut read);
            }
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
/// topic `topic` of `stream` with `options`, as the origin builds it.
fn topic_object(
    origin: &str,
    cluster_uid: u128,
    stream: &StreamResponse,
    (topic, options): (&TopicResponse, &TopicCreateOptions),
    created_revision: u64,
    now: u64,
) -> TopicObject {
    TopicObject {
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
        metadata_revision: 0,
    }
}

#[cfg(test)]
#[expect(
    clippy::shadow_unrelated,
    unused_results,
    reason = "test code reuses names or discards results it does not assert on"
)]
mod tests;
