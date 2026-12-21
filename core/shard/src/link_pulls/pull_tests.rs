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

//! A whole pull of a linked shadow topic, against an origin node on a
//! loopback socket that answers each read as the test tells it to, and a
//! shadow partition that takes every handover at once.

use std::cell::{Cell, RefCell};
use std::collections::HashSet;
use std::rc::Rc;
use std::time::{Duration, Instant};

use futures::channel::oneshot;
use futures::future::LocalBoxFuture;
use iggy_binary_protocol::codes::{
    FETCH_MESSAGES_CODE, GET_CLUSTER_IDENTITY_CODE, GET_PARTITION_EPOCH_ROUTE_CODE,
};
use iggy_binary_protocol::requests::messages::fetch_messages::FetchMessagesRequest;
use iggy_binary_protocol::responses::messages::fetch_messages::{
    FetchMessagesResponse, FetchMessagesSection, FetchMessagesSectionHeader,
};
use iggy_binary_protocol::responses::messages::partition_route::PartitionEpochRouteResponse;
use iggy_binary_protocol::responses::system::get_cluster_identity::{
    ClusterIdentityResponse, PeerIdentityResponse,
};
use iggy_binary_protocol::{PartitionContext, STATUS_OK, WireDecode, WireEncode};
use iggy_common::{Credentials, IggyError};
use message_bus::Shutdown;
use metadata::stm::stream::LinkedShadowSource;
use peer_link::testing::{Answer, FakePeer, Request};
use secrecy::SecretString;
use server_common::sharding::IggyNamespace;

use super::task::{FencedKey, TopicKey, TopicMembers, TopicPull};
use super::tests::record;
use super::{
    Handover, HandoverOutcome, LinkPullSettings, LinkedLogView, LinkedLogs, LinkedShadowPartition,
    PeerBucket, PullState,
};
use crate::metrics::{LinkedPartitionLabel, ShardMetrics};
use crate::peer_links::{
    LinkAddresses, LinkDial, PeerLinkEntry, PeerLinks, ResolverWake, SharedLinkAddresses,
    SharedLinkStatus,
};

const ORIGIN: &str = "dc-a";
const CLUSTER: u128 = 0x0a0a;
const INCARNATION: u64 = 5;
const MIN_BACKOFF: Duration = Duration::from_millis(300);
/// Bounds a pull that should stop on its own, so a regression fails the test
/// instead of hanging it.
const PULL_LIMIT: Duration = Duration::from_secs(10);

/// The shadow side of a pull: one linked shadow partition that this replica
/// leads, whose log takes every handover at once.
struct Shadow {
    links: Rc<PeerLinks>,
    metrics: ShardMetrics,
    partition: LinkedShadowPartition,
    next: Cell<u64>,
}

impl LinkedLogs for Shadow {
    fn shard_id(&self) -> u16 {
        0
    }

    fn metrics(&self) -> ShardMetrics {
        ShardMetrics::clone(&self.metrics)
    }

    fn peer_links(&self) -> Rc<PeerLinks> {
        Rc::clone(&self.links)
    }

    fn peer_bucket(&self, _: &str) -> Option<PeerBucket> {
        None
    }

    fn linked_partitions(&self) -> Vec<LinkedShadowPartition> {
        vec![self.partition.clone()]
    }

    fn linked_log(&self, _: IggyNamespace, _: u64) -> LinkedLogView {
        // Nothing commits, so the pull stores no position on the origin.
        LinkedLogView::Leading {
            next: self.next.get(),
            committed_next: 0,
        }
    }

    fn hand_over(
        &self,
        _: IggyNamespace,
        _: u64,
        handovers: Vec<Handover>,
    ) -> Result<oneshot::Receiver<HandoverOutcome>, Vec<Handover>> {
        if let Some(last) = handovers.last() {
            self.next.set(last.batch.end_offset());
        }
        let (done, outcome) = oneshot::channel();
        let _: Option<()> = done
            .send(HandoverOutcome {
                proposed: Vec::new(),
                stop: None,
            })
            .ok();
        Ok(outcome)
    }

    fn spawn(&self, future: LocalBoxFuture<'static, ()>) {
        compio::runtime::spawn(future).detach();
    }
}

/// The reads of the origin's partition 0, by the offset each started at,
/// with when the origin received it.
type Reads = Rc<RefCell<Vec<(u64, Instant)>>>;

/// An origin node of the cluster [`CLUSTER`] that leads partition 0 and
/// answers each read of it with `answer` of the offset the read starts at.
async fn origin(mut answer: impl FnMut(u64) -> Answer + 'static) -> (FakePeer, Reads) {
    let reads = Reads::default();
    let recorded = Rc::clone(&reads);
    let peer = FakePeer::start(move |request: &Request| match request.code {
        GET_CLUSTER_IDENTITY_CODE => Some(Answer::Payload(identity())),
        GET_PARTITION_EPOCH_ROUTE_CODE => Some(route()),
        FETCH_MESSAGES_CODE => {
            let fetch = FetchMessagesRequest::decode_from(&request.payload).unwrap();
            let from = fetch.targets[0].strategy.value;
            recorded.borrow_mut().push((from, Instant::now()));
            Some(answer(from))
        }
        _ => None,
    })
    .await;
    (peer, reads)
}

fn identity() -> Vec<u8> {
    PeerIdentityResponse {
        identity: ClusterIdentityResponse {
            name: "origin".to_owned(),
            geo_origin: ORIGIN.to_owned(),
            cluster_uid: Some(CLUSTER),
            predecessors: Vec::new(),
        },
        restored_revision: None,
    }
    .to_bytes()
    .to_vec()
}

fn route() -> Answer {
    Answer::Payload(
        PartitionEpochRouteResponse {
            incarnation: INCARNATION,
            configuration_epoch: 0,
            metadata_op: 1,
            view: 0,
            partitions_count: 1,
            primary_replica: 0,
        }
        .to_bytes()
        .to_vec(),
    )
}

/// A reply with the section of partition 0.
fn section(status: u32, current_offset: u64, next_offset: u64, records: &[u8]) -> Answer {
    let section = FetchMessagesSection {
        header: FetchMessagesSectionHeader {
            partition_id: 0,
            status,
            current_offset,
            messages_count: 0,
            context: PartitionContext {
                incarnation: INCARNATION,
                ..PartitionContext::default()
            },
            next_offset,
            records_len: u32::try_from(records.len()).unwrap(),
        },
        records,
    };
    Answer::Raw(
        FetchMessagesResponse {
            sections: vec![section],
        }
        .to_bytes()
        .unwrap()
        .to_vec(),
    )
}

fn refused(error: &IggyError) -> Answer {
    section(error.as_code(), 0, 0, &[])
}

/// An origin whose partition holds the batches 0..2 and 10..12 and nothing
/// in between, so the first read returns both and the shadow hands over
/// only the first. The read that goes out from 12 meanwhile gets `past_hole`,
/// and any other read is fenced, as a real origin fences every read of an
/// incarnation it no longer holds.
async fn origin_with_a_hole(past_hole: Answer) -> (FakePeer, Reads) {
    let mut past_hole = Some(past_hole);
    origin(move |from| match from {
        0 => {
            let mut records = record(0, 0, 0, 2);
            records.extend_from_slice(&record(0, 10, 0, 2));
            section(STATUS_OK, 11, 12, &records)
        }
        12 => past_hole
            .take()
            .unwrap_or_else(|| refused(&IggyError::HistoryUnavailable)),
        _ => refused(&IggyError::HistoryUnavailable),
    })
    .await
}

fn shadow_of(peer: &FakePeer) -> Shadow {
    let dial = LinkDial {
        tls: None,
        credentials: Credentials::UsernamePassword(
            "link".to_owned(),
            SecretString::from("secret".to_owned()),
        ),
        connect_timeout: Duration::from_secs(2),
        request_timeout: Duration::from_secs(2),
    };
    let addresses = LinkAddresses {
        seeds: vec![peer.address],
        hosts: Vec::new(),
    };
    let entry = PeerLinkEntry {
        origin: ORIGIN.to_owned(),
        dial: Some(dial),
        addresses: SharedLinkAddresses::new(addresses, ResolverWake::default()),
        status: SharedLinkStatus::configured(),
        store_status: None,
        accepted_successor: None,
    };
    Shadow {
        links: Rc::new(PeerLinks::new(vec![entry], ShardMetrics::for_shard())),
        metrics: ShardMetrics::for_shard(),
        partition: LinkedShadowPartition {
            namespace: IggyNamespace::new(1, 1, 0),
            created_revision: 3,
            source: LinkedShadowSource {
                origin: ORIGIN.to_owned(),
                cluster_uid: CLUSTER,
                stream_id: 1,
                topic_id: 1,
                incarnation: INCARNATION,
                tiers: false,
            },
        },
        next: Cell::new(0),
    }
}

fn label_of(partition: &LinkedShadowPartition) -> LinkedPartitionLabel {
    LinkedPartitionLabel {
        origin: ORIGIN.to_owned(),
        stream_id: 1,
        topic_id: 1,
        partition_id: u32::try_from(partition.namespace.partition_id()).unwrap(),
    }
}

/// Pull `shadow` with one read of a partition at a time until the pull
/// stops, and return the partitions it fenced.
async fn pull_until_stopped(shadow: &Rc<Shadow>) -> HashSet<FencedKey> {
    let mut settings = LinkPullSettings::new("dc-b".to_owned());
    settings.reads_in_flight = 1;
    settings.min_backoff = MIN_BACKOFF;
    settings.max_backoff = MIN_BACKOFF * 4;
    let fenced = Rc::new(RefCell::new(HashSet::new()));
    let pull = TopicPull::new(
        Rc::clone(shadow),
        TopicKey::of(&shadow.partition),
        Rc::new(TopicMembers::new(vec![shadow.partition.clone()])),
        Rc::new(settings),
        Rc::clone(&fenced),
    );
    let (_signal, token) = Shutdown::new();
    compio::time::timeout(PULL_LIMIT, pull.run(token))
        .await
        .unwrap();
    fenced.take()
}

fn offsets(reads: &Reads) -> Vec<u64> {
    reads.borrow().iter().map(|(from, _)| *from).collect()
}

#[compio::test]
async fn given_a_read_past_a_hole_when_the_origin_fences_it_after_the_shadow_moved_should_fence_the_partition_and_read_no_more()
 {
    let (peer, reads) = origin_with_a_hole(refused(&IggyError::HistoryUnavailable)).await;
    let shadow = Rc::new(shadow_of(&peer));

    let fenced = pull_until_stopped(&shadow).await;

    assert_eq!(shadow.next.get(), 2, "the batch before the hole");
    assert_eq!(
        offsets(&reads),
        [0, 12],
        "no read goes out after the origin fenced one"
    );
    assert!(fenced.contains(&FencedKey::of(&shadow.partition)));
    assert_eq!(
        shadow
            .metrics
            .geo_link_pull_state_value(&label_of(&shadow.partition)),
        Some(PullState::Fenced)
    );
}

#[compio::test]
async fn given_a_read_past_a_hole_when_the_origin_refuses_it_for_now_after_the_shadow_moved_should_read_again_after_the_backoff()
 {
    let (peer, reads) = origin_with_a_hole(refused(&IggyError::LifecycleBusy)).await;
    let shadow = Rc::new(shadow_of(&peer));

    let _: HashSet<FencedKey> = pull_until_stopped(&shadow).await;

    assert_eq!(offsets(&reads), [0, 12, 2]);
    let reads = reads.borrow();
    let gap = reads[2].1.duration_since(reads[1].1);
    assert!(
        gap >= MIN_BACKOFF,
        "the read after the refusal went out {gap:?} after it"
    );
}
