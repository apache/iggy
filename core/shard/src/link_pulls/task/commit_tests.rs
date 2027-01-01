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

//! What a pull counts once the partition answers a batch it proposed.

use metadata::stm::stream::LinkedShadowSource;
use partitions::LinkGeneration;

use super::super::follow::SkipReason;
use super::*;
use crate::peer_links::PeerLinks;

/// The shard as the pull sees it: it leads one linked shadow partition, and
/// its pump takes no handover.
struct Logs;

impl LinkedLogs for Logs {
    fn shard_id(&self) -> u16 {
        0
    }

    fn metrics(&self) -> ShardMetrics {
        ShardMetrics::for_shard()
    }

    fn peer_links(&self) -> Rc<PeerLinks> {
        Rc::default()
    }

    fn peer_bucket(&self, _: &str) -> Option<PeerBucket> {
        None
    }

    fn linked_partitions(&self) -> Vec<LinkedShadowPartition> {
        vec![member()]
    }

    fn linked_log(&self, _: IggyNamespace, _: u64) -> LinkedLogView {
        LinkedLogView::Leading {
            next: 84,
            committed_next: 50,
            generation: LinkGeneration {
                revision: 5,
                view: 0,
            },
        }
    }

    fn hand_over(
        &self,
        _: IggyNamespace,
        _: u64,
        handovers: Vec<Handover>,
        _: Option<crate::link_pulls::BucketFence>,
    ) -> Result<oneshot::Receiver<HandoverOutcome>, Vec<Handover>> {
        Err(handovers)
    }

    fn spawn(&self, _: LocalBoxFuture<'static, ()>) {}
}

fn member() -> LinkedShadowPartition {
    LinkedShadowPartition {
        namespace: IggyNamespace::new(1, 0, 0),
        created_revision: 5,
        source: LinkedShadowSource {
            origin: "dc-a".to_owned(),
            cluster_uid: 0x0a0a,
            stream_id: 1,
            topic_id: 0,
            incarnation: 7,
            tiers: false,
        },
    }
}

/// A pull of [`member`] whose partition proposed one batch.
fn pull_with_a_proposed_batch() -> TopicPull<Logs> {
    let mut pull = TopicPull::new(
        Rc::new(Logs),
        TopicKey::of(&member()),
        Rc::new(TopicMembers::new(vec![member()])),
        Rc::new(LinkPullSettings::new("dc-b".to_owned())),
        Rc::default(),
    );
    pull.refresh();
    pull.partitions.get_mut(&0).unwrap().commits = 1;
    pull
}

#[test]
fn given_a_batch_after_a_skip_when_the_partition_answers_should_count_the_skip_only_for_a_commit() {
    let skips = [Skip {
        from: 50,
        to: 80,
        reason: SkipReason::Gone,
    }];
    for (case, status, counted) in [
        ("a commit", Some(0), 30),
        (
            "a refusal",
            Some(IggyError::TransientNotCommitted.as_code()),
            0,
        ),
        ("a reply that was lost", None, 0),
    ] {
        let mut pull = pull_with_a_proposed_batch();
        let entry = pull.partitions[&0].entry;

        pull.on_committed((0, entry), Source::Link, 100, 5_000, &skips, status);

        let pulled = &pull.partitions[&0];
        assert_eq!(pulled.commits, 0, "{case}");
        assert_eq!(
            pull.metrics.geo_link_skipped_value(&pulled.label),
            counted,
            "{case}"
        );
    }
}
