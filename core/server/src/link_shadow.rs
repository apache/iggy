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

//! What a node answers a peer that recovers a `geo_link` topic: where this
//! cluster holds the linked shadow of one partition of it. The peer names
//! the topic as it wrote it, its origin, cluster, ids and creation revision,
//! not by its names, so it never reads a shadow of an earlier topic that had
//! the same name.

use std::rc::Rc;
use std::time::Instant;

use consensus::MetadataHandle;
use iggy_binary_protocol::requests::partitions::GetShadowPartitionRequest;
use iggy_binary_protocol::responses::partitions::ShadowPartitionResponse;
use iggy_binary_protocol::{PrepareHeader, WireDecode};
use iggy_common::IggyError;
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::stream::StreamsInner;
use server_common::Message;
use server_common::sharding::IggyNamespace;
use shard::peers::RECOVERY_PROBE_FENCE;
use shard::{PartitionRead, PartitionReadReply};
use tracing::{debug, warn};

use crate::namespace::stores_partition;
use crate::shell::{ShellBus, ShellShard};

/// Answer a `GetShadowPartition` request of the user `user_id`.
///
/// The asker restarts the partition past where the shadow ends, which a read
/// of the shadow's primary tells it, and a read tells only what committed. So
/// a primary whose copy of the shadow partition holds a batch it did not
/// commit yet names the partition as [`ShadowPartitionResponse::Unsettled`],
/// and the asker takes the end of a read at it only as where the shadow ends
/// at least, see [`PartitionRead::Uncommitted`]. The asker still reads the
/// committed messages of such a copy, which can be the only copy of a tail
/// when the backups do not answer. A node that stores a copy it cannot
/// answer for yet refuses to name the partition.
///
/// # Errors
/// [`IggyError::InvalidCommand`] for a body that does not decode,
/// [`IggyError::Unauthenticated`] without a user,
/// [`IggyError::Unauthorized`] when the user may not poll the shadow topic,
/// and [`IggyError::TransientNotAccepted`] while this node cannot tell yet
/// whether the shadow holds the asker's log, or what its copy of the
/// partition holds.
pub async fn build_shadow_partition_response<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    body: &[u8],
    user_id: Option<u32>,
) -> Result<(ShadowPartitionResponse, Option<IggyNamespace>), IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let request =
        GetShadowPartitionRequest::decode_from(body).map_err(|_| IggyError::InvalidCommand)?;
    let response = shadow_partition_response(shard, &request, user_id)?;
    let ShadowPartitionResponse::Held {
        stream_id,
        topic_id,
        incarnation,
    } = response
    else {
        return Ok((response, None));
    };
    let namespace = IggyNamespace::new(
        usize::try_from(stream_id).map_err(|_| IggyError::InvalidCommand)?,
        usize::try_from(topic_id).map_err(|_| IggyError::InvalidCommand)?,
        usize::try_from(request.partition_id).map_err(|_| IggyError::InvalidCommand)?,
    );
    let reply = shard
        .partition_read(namespace, PartitionRead::Uncommitted)
        .await;
    match copy_state(
        reply.as_ref(),
        incarnation,
        stores_partition(shard, namespace),
    ) {
        CopyState::Settled => Ok((response, Some(namespace))),
        CopyState::Unsettled => {
            debug!(
                namespace_raw = namespace.inner(),
                "the copy of a shadow partition that a recovery asks about may hold a batch it \
                 did not commit"
            );
            Ok((
                ShadowPartitionResponse::Unsettled {
                    stream_id,
                    topic_id,
                    incarnation,
                },
                Some(namespace),
            ))
        }
        CopyState::Unknown => {
            debug!(
                namespace_raw = namespace.inner(),
                "the copy of a shadow partition that a recovery asks about cannot tell yet what it \
                 holds"
            );
            Err(IggyError::TransientNotAccepted)
        }
    }
}

/// What a node whose metadata names the shadow partition can say of its
/// copy, see [`copy_state`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CopyState {
    /// A read at the node ends where the shadow ends.
    Settled,
    /// The copy may hold batches that it did not commit or apply yet, or this
    /// node does not currently lead a settled copy of the partition (including
    /// backups and nodes that store no copy, which can gain a copy after a
    /// voter move before the follow-up read), so a read at the node ends where
    /// the shadow ends at least.
    Unsettled,
    /// The node stores a copy it cannot answer for yet.
    Unknown,
}

/// What a node whose metadata names the shadow partition at `incarnation`
/// can say of its copy, given `reply`, the answer of the partition's owner
/// to [`PartitionRead::Uncommitted`], and whether metadata says the node
/// `stores` a copy. A node that stores none still names the shadow as
/// unsettled so it cannot vouch for a read if a voter move elects it primary
/// before the read. One that stores a copy that is not built yet, or another
/// incarnation of it, cannot tell what it holds.
const fn copy_state(
    reply: Option<&PartitionReadReply>,
    incarnation: u64,
    stores: bool,
) -> CopyState {
    match reply {
        Some(PartitionReadReply::NotFound) if !stores => CopyState::Unsettled,
        Some(PartitionReadReply::Uncommitted {
            pending,
            created_revision,
        }) if *created_revision == incarnation => {
            if *pending {
                CopyState::Unsettled
            } else {
                CopyState::Settled
            }
        }
        _ => CopyState::Unknown,
    }
}

/// What metadata answers to `request`, with the probe of the asker noted.
fn shadow_partition_response<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    request: &GetShadowPartitionRequest,
    user_id: Option<u32>,
) -> Result<ShadowPartitionResponse, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let user_id = user_id.ok_or(IggyError::Unauthenticated)?;
    let metadata = shard.plane.metadata();
    let held = metadata
        .mux_stm
        .streams()
        .read(|inner| shadow_partition(inner, request));
    let Some(held) = held else {
        return Ok(ShadowPartitionResponse::NotHeld);
    };
    let ShadowHeld {
        stream_id,
        topic_id,
        incarnation,
        ..
    } = held;
    metadata
        .mux_stm
        .users()
        .authorize(|permissioner| permissioner.poll_messages(user_id, stream_id, topic_id))?;
    // The asker restarts the partition past what the shadow holds now, so
    // the shadow must take no more of the asker's predecessor from its
    // bucket, which this node goes on reading until its next check of the
    // root. The link still pulls, and the asker writes nothing before it
    // claims the root.
    if held.fences_catch_up(request)
        && let Some(peer) = shard.peer_stores().get(&request.origin)
        && peer
            .shared_status()
            .note_recovery_probe(request.origin_cluster_uid, Instant::now())
    {
        warn!(
            origin = %request.origin,
            retired_cluster_uid = format!("{:032x}", request.origin_cluster_uid),
            successor_cluster_uid = format!("{:032x}", request.successor_cluster_uid),
            fence = ?RECOVERY_PROBE_FENCE,
            "a cluster that recovers the origin asked where this node holds its shadows; the \
             shadows of the lost cluster take nothing from its bucket until this long after the \
             last such question, and the link still pulls"
        );
    }
    // The peer cannot tell yet whether the shadow holds the asker's log, and
    // an answer that it holds none would let the asker reuse its offsets.
    let incarnation = incarnation.ok_or(IggyError::TransientNotAccepted)?;
    Ok(ShadowPartitionResponse::Held {
        stream_id: u32::try_from(stream_id).map_err(|_| IggyError::InvalidCommand)?,
        topic_id: u32::try_from(topic_id).map_err(|_| IggyError::InvalidCommand)?,
        incarnation,
    })
}

/// The linked shadow topic that matches the partition a request names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShadowHeld {
    pub stream_id: usize,
    pub topic_id: usize,
    /// The revision of the partition. `None` while the shadow topic holds
    /// the log of a cluster before the asker's, which no successor proved
    /// or ruled out yet: it can hold the asker's log or another one.
    pub incarnation: Option<u64>,
    /// The cluster whose log the shadow topic holds.
    pub log_of: u128,
}

impl ShadowHeld {
    /// Whether `request` asks, for a successor of the cluster it names, about
    /// the log of that cluster that the shadow holds, which stops the bucket
    /// catch-up of the shadows of that cluster. A request can name any
    /// successor, so only a cluster whose log a shadow here holds is noted.
    #[must_use]
    pub const fn fences_catch_up(&self, request: &GetShadowPartitionRequest) -> bool {
        let for_a_successor = request.successor_cluster_uid != request.origin_cluster_uid;
        for_a_successor && self.log_of == request.origin_cluster_uid
    }
}

/// The linked shadow topic that holds the partition `request` names, `None`
/// when no shadow topic holds it.
#[must_use]
pub fn shadow_partition(
    inner: &StreamsInner,
    request: &GetShadowPartitionRequest,
) -> Option<ShadowHeld> {
    let topic_id = usize::try_from(request.topic_id).ok()?;
    let partition_id = usize::try_from(request.partition_id).ok()?;
    inner.items.iter().find_map(|(stream_id, stream)| {
        let source = stream.shadow.as_ref()?;
        if source.origin != request.origin || source.stream_id != request.stream_id {
            return None;
        }
        let topic = stream.topics.get(topic_id)?;
        let shadow = topic.shadow.as_ref()?;
        // A shadow topic that its stream's cluster did not prove yet holds the
        // log of the cluster before it, not the one of a topic under its key.
        let holds_log_of = shadow.proven_from.unwrap_or(source.cluster_uid);
        let from_the_cluster = holds_log_of == request.origin_cluster_uid
            || holds_log_of == request.successor_cluster_uid;
        let unresolved = shadow.is_unproven() && !shadow.not_restored;
        if !(from_the_cluster || unresolved)
            || !shadow.is_linked()
            || shadow.created_revision != request.created_revision
        {
            return None;
        }
        let partition = topic.partitions.get(partition_id)?;
        Some(ShadowHeld {
            stream_id,
            topic_id,
            incarnation: from_the_cluster.then_some(partition.created_revision),
            log_of: holds_log_of,
        })
    })
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code reuses names or discards results it does not assert on"
)]
mod tests {
    use std::sync::Arc;

    use iggy_common::{GeoMode, IggyTimestamp};
    use metadata::stm::shadow::{ShadowRetention, ShadowStream, ShadowTopic};
    use metadata::stm::stamped_slab::WITHOUT_OP;
    use metadata::stm::stream::{Partition, Stream, Topic};

    use super::*;

    const ORIGIN: &str = "dc-a";
    const RETIRED: u128 = 0xA;
    const SUCCESSOR: u128 = 0xB;
    const ORIGIN_STREAM_ID: u64 = 7;
    const DELETED_REVISION: u64 = 30;
    const RECREATED_REVISION: u64 = 41;
    const SHADOW_PARTITION_REVISION: u64 = 12;

    fn shadow_topic(created_revision: u64, geo_mode: GeoMode) -> Topic {
        let mut topic = Topic::default();
        topic.partitions.push(Partition::new(
            0,
            0,
            IggyTimestamp::default(),
            SHADOW_PARTITION_REVISION,
            0,
        ));
        topic.shadow = Some(ShadowTopic {
            created_revision,
            deleted_at: None,
            retention: ShadowRetention::default(),
            geo_mode,
            origin_tiers: false,
            published: false,
            proven_from: None,
            not_restored: false,
        });
        topic
    }

    /// A shadow stream of [`ORIGIN`]'s stream that came from `cluster_uid`,
    /// in slot 1, with the shadow of the topic that the origin created at
    /// `created_revision` in topic slot 0.
    fn catalog(cluster_uid: u128, created_revision: u64, geo_mode: GeoMode) -> StreamsInner {
        let mut shadow_stream = Stream::default();
        shadow_stream.shadow = Some(ShadowStream {
            origin: ORIGIN.to_owned(),
            cluster_uid,
            stream_id: ORIGIN_STREAM_ID,
        });
        shadow_stream
            .topics
            .insert(shadow_topic(created_revision, geo_mode));
        let mut inner = StreamsInner::default();
        inner.items.insert(Arc::new(Stream::default()), WITHOUT_OP);
        inner.items.insert(Arc::new(shadow_stream), WITHOUT_OP);
        inner
    }

    fn request() -> GetShadowPartitionRequest {
        GetShadowPartitionRequest {
            origin: ORIGIN.to_owned(),
            stream_id: ORIGIN_STREAM_ID,
            topic_id: 0,
            created_revision: RECREATED_REVISION,
            origin_cluster_uid: RETIRED,
            successor_cluster_uid: SUCCESSOR,
            partition_id: 0,
        }
    }

    #[test]
    fn given_the_shadow_of_the_topic_when_asked_should_answer_its_partition() {
        for cluster_uid in [RETIRED, SUCCESSOR] {
            let inner = catalog(cluster_uid, RECREATED_REVISION, GeoMode::GeoLink);
            assert_eq!(
                shadow_partition(&inner, &request()),
                Some(ShadowHeld {
                    log_of: cluster_uid,
                    ..held()
                })
            );
        }
    }

    #[test]
    fn given_questions_about_a_shadow_when_noting_them_should_fence_only_for_the_cluster_whose_log_it_holds()
     {
        let inner = catalog(RETIRED, RECREATED_REVISION, GeoMode::GeoLink);
        let made_up = GetShadowPartitionRequest {
            origin_cluster_uid: 0xEE,
            successor_cluster_uid: RETIRED,
            ..request()
        };
        let not_recovering = GetShadowPartitionRequest {
            successor_cluster_uid: RETIRED,
            ..request()
        };

        let asked = shadow_partition(&inner, &request()).unwrap();
        assert!(asked.fences_catch_up(&request()));
        for request in [made_up, not_recovering] {
            let held = shadow_partition(&inner, &request).expect("the request names the shadow");
            assert!(!held.fences_catch_up(&request), "{request:?}");
        }
    }

    #[test]
    fn given_what_the_copy_of_the_partition_says_when_naming_it_should_mark_uncommitted_batches_and_refuse_while_it_cannot_tell()
     {
        const REVISION: u64 = SHADOW_PARTITION_REVISION;
        let reply = |pending, created_revision| PartitionReadReply::Uncommitted {
            pending,
            created_revision,
        };
        let not_found = PartitionReadReply::NotFound;

        assert_eq!(
            copy_state(Some(&reply(false, REVISION)), REVISION, true),
            CopyState::Settled
        );
        assert_eq!(
            copy_state(Some(&reply(true, REVISION)), REVISION, true),
            CopyState::Unsettled,
            "a batch waits for its commit"
        );
        for pending in [false, true] {
            assert_eq!(
                copy_state(Some(&reply(pending, REVISION + 1)), REVISION, true),
                CopyState::Unknown,
                "another incarnation answered"
            );
        }
        assert_eq!(
            copy_state(Some(&not_found), REVISION, false),
            CopyState::Unsettled,
            "the node stores no copy, so it cannot vouch as settled if a move elects it"
        );
        assert_eq!(
            copy_state(Some(&not_found), REVISION, true),
            CopyState::Unknown,
            "the node stores a copy it did not build yet"
        );
        assert_eq!(
            copy_state(None, REVISION, true),
            CopyState::Unknown,
            "the owner did not answer"
        );
    }

    #[test]
    fn given_the_shadow_of_a_deleted_topic_of_the_same_name_when_asked_should_hold_none() {
        let inner = catalog(RETIRED, DELETED_REVISION, GeoMode::GeoLink);

        assert_eq!(shadow_partition(&inner, &request()), None);
    }

    #[test]
    fn given_a_shadow_of_another_cluster_stream_topic_or_partition_when_asked_should_hold_none() {
        let inner = catalog(RETIRED, RECREATED_REVISION, GeoMode::GeoLink);
        for request in [
            GetShadowPartitionRequest {
                origin_cluster_uid: 0xC,
                successor_cluster_uid: 0xD,
                ..request()
            },
            GetShadowPartitionRequest {
                origin: "dc-z".to_owned(),
                ..request()
            },
            GetShadowPartitionRequest {
                stream_id: ORIGIN_STREAM_ID + 1,
                ..request()
            },
            GetShadowPartitionRequest {
                topic_id: 1,
                ..request()
            },
            GetShadowPartitionRequest {
                partition_id: 1,
                ..request()
            },
        ] {
            assert_eq!(shadow_partition(&inner, &request), None, "{request:?}");
        }
        let store_read = catalog(RETIRED, RECREATED_REVISION, GeoMode::Geo);
        assert_eq!(shadow_partition(&store_read, &request()), None);
    }

    fn held() -> ShadowHeld {
        ShadowHeld {
            stream_id: 1,
            topic_id: 0,
            incarnation: Some(SHADOW_PARTITION_REVISION),
            log_of: RETIRED,
        }
    }

    /// The shadow of `catalog` whose stream follows `cluster_uid`, holding
    /// the log of [`RETIRED`] that `cluster_uid` did not prove.
    fn unproven(cluster_uid: u128, not_restored: bool) -> StreamsInner {
        let mut inner = catalog(cluster_uid, RECREATED_REVISION, GeoMode::GeoLink);
        let mut stream = inner.items[1].as_ref().clone();
        let shadow = stream.topics[0].shadow.as_mut().unwrap();
        shadow.proven_from = Some(RETIRED);
        shadow.not_restored = not_restored;
        inner.items = StreamsInner::default().items;
        inner.items.insert(Arc::new(Stream::default()), WITHOUT_OP);
        inner.items.insert(Arc::new(stream), WITHOUT_OP);
        inner
    }

    #[test]
    fn given_an_unproven_shadow_when_asked_for_the_cluster_whose_log_it_holds_should_answer_it() {
        let inner = unproven(SUCCESSOR, false);

        assert_eq!(shadow_partition(&inner, &request()), Some(held()));
    }

    /// After a second recovery the shadow can hold the tail of the cluster
    /// that asks, or the log of another topic under the same key.
    #[test]
    fn given_an_unproven_shadow_after_two_recoveries_when_the_next_cluster_asks_should_answer_it_unresolved()
     {
        const NEXT: u128 = 0xC;
        let inner = unproven(NEXT, false);
        let of_the_successor = GetShadowPartitionRequest {
            origin_cluster_uid: SUCCESSOR,
            successor_cluster_uid: NEXT,
            ..request()
        };

        assert_eq!(
            shadow_partition(&inner, &of_the_successor),
            Some(ShadowHeld {
                incarnation: None,
                ..held()
            })
        );
        let ruled_out = unproven(NEXT, true);
        assert_eq!(shadow_partition(&ruled_out, &of_the_successor), None);
    }
}
