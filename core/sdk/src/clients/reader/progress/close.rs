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

use std::collections::{BTreeMap, BTreeSet};

use futures::stream::{self, StreamExt};
use iggy_binary_protocol::primitives::partition_history::PartitionContext;
use iggy_common::{Checkpoint, ConsumerKind, IggyError, PolledMessages};
use tracing::error;

use super::{MAX_CONCURRENT_CLOSE_STORES, Progress, same_incarnation_and_owner};

#[derive(Debug, Clone, Copy)]
enum Rewind {
    Batch(Checkpoint),
    Restore(Checkpoint),
    Undecoded(Checkpoint),
    Delivered(Checkpoint),
}

impl Progress {
    /// The `OnRead` close: the server stored the offsets of `undelivered`, so the offset of
    /// each partition moves back to its last delivered message. A partition that delivered
    /// nothing in the history of a batch moves before that batch, whatever the start of the
    /// reader, because the next reader resumes after the stored offset. `owned` limits a group
    /// member to the partitions that it still owns. Every partition is tried, and the first
    /// failure is the error.
    pub(crate) async fn rewind(
        &self,
        undelivered: Vec<PolledMessages>,
        owned: Option<&[u32]>,
    ) -> Result<(), IggyError> {
        let unresolved = self.unresolved_probes.get();
        let uncertain = unresolved
            .and_then(|probes| probes.values().next().copied())
            .map(IggyError::FetchProgressUncertain);
        let excluded = |partition: u32| {
            self.blocked.contains_key(&partition)
                || owned.is_some_and(|owned| !owned.contains(&partition))
                || unresolved.is_some_and(|probes| probes.contains_key(&partition))
        };
        let mut rewound = BTreeSet::new();
        let mut rewound_partitions = BTreeSet::new();
        let mut writes = BTreeMap::<u32, Vec<(usize, Rewind)>>::new();
        let mut sequence = 0;
        let mut schedule = |partition, step| {
            writes.entry(partition).or_default().push((sequence, step));
            sequence += 1;
        };
        for polled in undelivered {
            let partition_id = polled.partition_id;
            // A batch of an earlier assignment decides nothing: another member can have read the
            // partition since, and the server refuses a store under the old owner.
            if excluded(partition_id)
                || polled.stamp().map(|stamp| stamp.generation) != self.generation(partition_id)
            {
                continue;
            }
            let (Some(first), Some(last)) = (polled.checkpoint_at(0), polled.checkpoint()) else {
                continue;
            };
            // The server refuses the final store of a message delivered in
            // another history, so that store cannot rewind this batch.
            if self.delivered_here(partition_id).is_some_and(|delivered| {
                same_incarnation_and_owner(delivered.context(), polled.context())
            }) {
                let _: Option<Checkpoint> = self.committed.insert(partition_id, last);
                continue;
            }
            // The batches of one history arrive in offset order, so the first
            // one holds the oldest undelivered message of that history.
            let history = (
                partition_id,
                polled.context().incarnation,
                polled.context().owner_generation,
            );
            if !rewound.insert(history) {
                continue;
            }
            let _: bool = rewound_partitions.insert(partition_id);
            schedule(partition_id, Rewind::Batch(first));
        }
        let restores = std::mem::take(&mut self.generations().restores);
        for (&partition, &before) in &restores {
            if excluded(partition)
                || rewound_partitions.contains(&partition)
                || self.delivered_here(partition).is_some()
            {
                continue;
            }
            let start = self
                .undecoded(partition)
                .filter(|start| before.is_some_and(|offset| offset >= start.offset()))
                .unwrap_or_else(|| {
                    let resume = before.map_or(0, |offset| offset.saturating_add(1));
                    Checkpoint::new(partition, resume, PartitionContext::default())
                });
            schedule(partition, Rewind::Restore(start));
        }
        let mut undecoded: Vec<_> = self.undecoded.iter().map(|entry| *entry.value()).collect();
        undecoded.sort_unstable_by_key(Checkpoint::partition_id);
        for start in undecoded {
            let partition = start.partition_id();
            if excluded(partition)
                || restores.contains_key(&partition)
                || (start.context() == PartitionContext::default()
                    && rewound_partitions.contains(&partition))
            {
                continue;
            }
            schedule(partition, Rewind::Undecoded(start));
        }
        let mut delivered = self.unstored_delivered(owned);
        delivered.sort_unstable_by_key(Checkpoint::partition_id);
        for checkpoint in delivered {
            let partition = checkpoint.partition_id();
            if !excluded(partition) && !rewound_partitions.contains(&partition) {
                schedule(partition, Rewind::Delivered(checkpoint));
            }
        }

        // Preserve the error order of the four stages without a barrier between partitions.
        let mut results = stream::iter(writes.into_values())
            .map(|steps| self.rewind_partition(steps))
            .buffer_unordered(MAX_CONCURRENT_CLOSE_STORES);
        let mut failure = None;
        while let Some(outcome) = results.next().await {
            if let Some((index, error)) = outcome
                && failure.as_ref().is_none_or(|(first, _)| index < *first)
            {
                failure = Some((index, error));
            }
        }
        uncertain
            .or_else(|| failure.map(|(_, error)| error))
            .map_or(Ok(()), Err)
    }

    async fn rewind_partition(&self, steps: Vec<(usize, Rewind)>) -> Option<(usize, IggyError)> {
        let mut failure = None;
        for (index, step) in steps {
            let checkpoint = match step {
                Rewind::Batch(start)
                | Rewind::Restore(start)
                | Rewind::Undecoded(start)
                | Rewind::Delivered(start) => start,
            };
            let partition = checkpoint.partition_id();
            if self.blocked.contains_key(&partition) {
                break;
            }
            let assignment = self.assignment(partition, checkpoint.stamp());
            let result = match step {
                Rewind::Restore(start)
                    if self.consumer.kind == ConsumerKind::ConsumerGroup
                        && start.context() == PartitionContext::default() =>
                {
                    self.rewind_group_restore(start).await
                }
                Rewind::Batch(start) | Rewind::Restore(start) => self.rewind_before(start).await,
                Rewind::Undecoded(start) => {
                    let without_history = start.context() == PartitionContext::default();
                    if self.undecoded(partition) != Some(start)
                        || self.delivered_here(partition).is_some_and(|delivered| {
                            without_history
                                || same_incarnation_and_owner(delivered.context(), start.context())
                        })
                        || self.last_committed(partition).is_some_and(|committed| {
                            same_incarnation_and_owner(committed.context(), start.context())
                                && committed.offset() >= start.offset()
                        })
                    {
                        continue;
                    }
                    self.rewind_undecoded(start).await
                }
                Rewind::Delivered(delivered) => {
                    if self.delivered_here(partition).is_none()
                        || self.last_committed(partition).is_some_and(|committed| {
                            committed == delivered
                                || !same_incarnation_and_owner(
                                    committed.context(),
                                    delivered.context(),
                                )
                        })
                    {
                        continue;
                    }
                    self.store(delivered).await
                }
            };
            if let Err(error) = self.abandon_unknown(result).await
                && !self.ended_by_other_member(partition, assignment, &error)
            {
                error!(partition, ?step, %error, "Failed to rewind the consumer offset");
                let _: &mut _ = failure.get_or_insert((index, error));
            } else if matches!(step, Rewind::Undecoded(_)) {
                self.forget_undecoded(partition);
            }
        }
        failure
    }

    fn ended_by_other_member(
        &self,
        partition_id: u32,
        assignment: Option<u64>,
        error: &IggyError,
    ) -> bool {
        assignment.is_some()
            && matches!(error, IggyError::ConsumerGroupPartitionNotOwned(..))
            && self.assignment(partition_id, None) != assignment
    }
}
