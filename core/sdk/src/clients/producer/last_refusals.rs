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

//! The last writes of a stopping background producer whose worker knows no partition for them.

use super::send_targets::explicit_partition;
use super::{ChunkAttempts, ProducerCore};
use crate::clients::producer_sharding::Destination;
use crate::links::OPERATION_TIMEOUT;
use iggy_common::{
    Identifier, IggyError, IggyMessage, Partitioning, PartitioningKind, SendMessagesResponse,
    binary_operation_deadline, with_binary_deadline,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use tokio::time::Instant;

/// What refused a batch or left it unanswered after the write retries ended. The batches that
/// wait behind it fail without a request, because each such write took up to a whole operation
/// deadline.
#[derive(Default)]
pub(super) struct LastRefusals(Mutex<HashMap<Refused, Refusal>>);

#[derive(PartialEq, Eq, Hash)]
struct Refused {
    topic: Destination,
    /// The partition that refused a write, `None` when no partition of the topic is known.
    partition_id: Option<u32>,
}

struct Refusal {
    /// The batches that come to their write before this are still sent.
    from: Instant,
    /// Lives as long as a batch of the topic waits. The refusal ends with it.
    topic_order: Option<Weak<Destination>>,
}

/// The topic of a batch, the same for every name that its waiting batches give it.
struct Topic {
    name: Destination,
    order: Option<Weak<Destination>>,
}

impl ProducerCore {
    /// Sends a background batch that comes to its write without a partition. Once the write
    /// retries ended, the batch fails at once when its own partition refused an earlier one, and
    /// the batches of the other partitions are still written. The batches that the server places
    /// are sent for one more operation deadline after the first refusal or missing answer, and
    /// the last of them ends with it.
    pub(super) async fn send_unrouted(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        partitioning: &Arc<Partitioning>,
        chunk: &mut ChunkAttempts,
        messages: &mut [IggyMessage],
    ) -> Result<SendMessagesResponse, IggyError> {
        if !self.retries_ended() {
            let sent = self
                .send_until_settled(stream, topic, partitioning, chunk, messages)
                .await;
            if took_a_deadline(&sent)
                && self.retries_ended()
                && let Ok(refusable) = self.refusable_topic(stream, topic).await
            {
                let selected = (partitioning.kind == PartitioningKind::PartitionId)
                    .then(|| explicit_partition(partitioning))
                    .flatten();
                self.last_refusals.add(&refusable, selected);
            }
            return sent;
        }
        with_binary_deadline(binary_operation_deadline(), async {
            let refusable = self.refusable_topic(stream, topic).await?;
            let placed_until = (partitioning.kind != PartitioningKind::PartitionId)
                .then(|| self.last_refusals.holds_from(&refusable, None))
                .flatten();
            let deadline = placed_until.unwrap_or_else(binary_operation_deadline);
            with_binary_deadline(deadline, async {
                let selected = self
                    .last_partition(stream, topic, &refusable, partitioning)
                    .await?;
                chunk.selected = selected;
                let sent = self
                    .send_until_settled(stream, topic, partitioning, chunk, messages)
                    .await;
                if took_a_deadline(&sent) {
                    self.last_refusals.add(&refusable, selected);
                }
                sent
            })
            .await
        })
        .await
    }

    async fn refusable_topic(
        &self,
        stream: &Identifier,
        topic: &Identifier,
    ) -> Result<Topic, IggyError> {
        let name = self
            .requested_topic(&Arc::new(stream.clone()), &Arc::new(topic.clone()))
            .await?;
        let order = self.topic_orders.live_order(&name);
        Ok(Topic {
            name: order.as_deref().cloned().unwrap_or(name),
            order: order.as_ref().map(Arc::downgrade),
        })
    }

    /// The partition of a batch after the retries ended, `None` when the server picks it.
    async fn last_partition(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        refusable: &Topic,
        partitioning: &Partitioning,
    ) -> Result<Option<u32>, IggyError> {
        let selected = if partitioning.kind == PartitioningKind::PartitionId {
            explicit_partition(partitioning)
        } else if self.last_refusals.cover(refusable, None) {
            return Err(IggyError::TransientNotAccepted);
        } else {
            match self
                .select_partition(stream, topic, partitioning, false)
                .await
            {
                Ok(partition_id) => Some(partition_id),
                Err(IggyError::FeatureUnavailable) => None,
                Err(error) => {
                    if error == IggyError::TransientNotAccepted {
                        self.last_refusals.add_from(refusable, None, Instant::now());
                    }
                    return Err(error);
                }
            }
        };
        if selected.is_some() && self.last_refusals.cover(refusable, selected) {
            return Err(IggyError::TransientNotAccepted);
        }
        Ok(selected)
    }
}

/// Whether a write failed in a way that the next one to its partition can repeat, after up to a
/// whole operation deadline.
const fn took_a_deadline(sent: &Result<SendMessagesResponse, IggyError>) -> bool {
    matches!(
        sent,
        Err(IggyError::TransientNotAccepted
            | IggyError::TransientNotCommitted
            | IggyError::FreeSpaceReserveReached)
    )
}

impl LastRefusals {
    /// Notes a write to `partition_id`, `None` when the server picked the partition.
    fn add(&self, topic: &Topic, partition_id: Option<u32>) {
        let mut from = Instant::now();
        if partition_id.is_none() {
            // The server can pick another partition for the next batch.
            from += OPERATION_TIMEOUT;
        }
        self.add_from(topic, partition_id, from);
    }

    /// Keeps an earlier refusal that still holds.
    fn add_from(&self, topic: &Topic, partition_id: Option<u32>, from: Instant) {
        let refused = Refused::of(topic, partition_id);
        let refusal = Refusal {
            from,
            topic_order: topic.order.clone(),
        };
        let mut refusals = self.refusals();
        if refusals.get(&refused).is_none_or(Refusal::ended) {
            let _: Option<Refusal> = refusals.insert(refused, refusal);
        }
    }

    /// Whether a batch for this target fails without a request by now.
    fn cover(&self, topic: &Topic, partition_id: Option<u32>) -> bool {
        self.holds_from(topic, partition_id)
            .is_some_and(|from| from <= Instant::now())
    }

    /// From when the batches for this target fail without a request, `None` when nothing refused
    /// one.
    fn holds_from(&self, topic: &Topic, partition_id: Option<u32>) -> Option<Instant> {
        self.refusals()
            .get(&Refused::of(topic, partition_id))
            .filter(|refusal| !refusal.ended())
            .map(|refusal| refusal.from)
    }

    fn refusals(&self) -> MutexGuard<'_, HashMap<Refused, Refusal>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Refusal {
    fn ended(&self) -> bool {
        self.topic_order
            .as_ref()
            .is_some_and(|order| order.strong_count() == 0)
    }
}

impl Refused {
    fn of(topic: &Topic, partition_id: Option<u32>) -> Self {
        Self {
            topic: topic.name.clone(),
            partition_id,
        }
    }
}
