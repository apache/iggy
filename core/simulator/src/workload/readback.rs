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

//! Check data acknowledged by sends and returned by polls.
//!
//! Every message a poll serves must be committed: when the reply arrives, some
//! live replica of the same partition incarnation must hold a committed prefix
//! that covers it, and at quiesce the committed log must hold the same message at
//! the same offset. Two polls that read one offset of one incarnation must agree.

mod files;

use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hasher};

use bytes::Buf;
use consensus::PartitionsHandle;
use iggy_binary_protocol::placement::PlacedBatch;
use iggy_binary_protocol::responses::messages::{PollMessagesResponse, SendMessagesResponse};
use iggy_binary_protocol::{Operation, ReplyHeader, RoutedRequestHeader, WireDecode};
use partitions::IggyPartition;
use server_common::Message;
use server_common::send_messages::{
    BatchRef, PREPARE_SPLIT_POINT, decode_batch_slice, decode_prepare_batch,
};
use server_common::sharding::IggyNamespace;

use crate::Simulator;
use crate::bus::SharedSimOutbox;
use crate::deps::SimSuperblock;

type SimPartition = IggyPartition<SharedSimOutbox, SimSuperblock>;

/// A successful send can omit the confirmation. The simulator still supplies
/// a unique message id, so that acknowledgement remains checkable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Confirmation {
    Offset(u64),
    MessageId(u128),
}

/// One message as a poll or the committed log holds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Served {
    id: u128,
    payload_digest: u64,
}

impl Served {
    fn new(id: u128, payload: &[u8]) -> Self {
        let mut hasher = DefaultHasher::new();
        hasher.write(payload);
        Self {
            id,
            payload_digest: hasher.finish(),
        }
    }
}

/// A served poll that still owes the committed-prefix check.
#[derive(Debug, Clone, Copy)]
struct PendingPoll {
    namespace: IggyNamespace,
    incarnation: u64,
    /// One past the highest offset served.
    end: u64,
    /// [`PollReadback::epoch`] when the poll was built.
    epoch: u64,
    client: u128,
    request: u64,
}

/// Counts for the run summary.
#[derive(Debug, Default, Clone, Copy)]
pub struct PollStats {
    /// Polls that served at least one message.
    pub polls_served: u64,
    /// Messages that all served polls returned.
    pub messages_served: u64,
    /// Served polls whose messages a live committed prefix covered on arrival.
    pub polls_compared: u64,
    /// Served polls whose server could have crashed while the reply was on the
    /// wire. Only the quiesce comparison checks them.
    pub polls_deferred: u64,
    /// Served messages compared against the committed log at quiesce.
    pub messages_compared_at_quiesce: u64,
    /// Served messages without retained bytes on at least one live host, including
    /// incarnations no live replica hosts anymore. These are not full comparisons.
    pub messages_unverifiable_at_quiesce: u64,
    /// Polls as the consumer group that a partition answered with messages
    /// or with none, but not with the re-sync sentinel.
    pub group_polls_served: u64,
    /// Group polls answered with the re-sync sentinel by a partition that installed
    /// another owner.
    pub group_polls_fenced: u64,
    /// Served group polls that saw a different owner generation than the previous
    /// served group poll of the same partition incarnation.
    pub owner_changes: u64,
}

/// The client's observations survive independently of all replicas.
#[derive(Debug, Default)]
struct Observations {
    served: BTreeMap<u64, Served>,
    acknowledged: BTreeMap<Confirmation, Served>,
}

/// Served and acknowledged messages, keyed by partition incarnation.
#[derive(Debug, Default)]
pub struct PollReadback {
    observations: BTreeMap<(IggyNamespace, u64), Observations>,
    pending: Vec<PendingPoll>,
    /// Epoch each in-flight poll was built in, by `(client, request)`.
    built: BTreeMap<(u128, u64), u64>,
    group_owners: BTreeMap<(IggyNamespace, u64), u64>,
    /// Crashed replica count and the sum of metadata incarnations last seen. A
    /// crash raises the count and a restart raises the sum, so any crash or
    /// restart changes the pair.
    liveness: (usize, u128),
    /// Bumped whenever `liveness` changes.
    epoch: u64,
    stats: PollStats,
}

impl PollReadback {
    /// The poll counters so far.
    #[must_use]
    pub const fn stats(&self) -> PollStats {
        self.stats
    }

    /// Advance the epoch if a replica crashed or restarted since the last call.
    pub fn observe_liveness(&mut self, sim: &Simulator) {
        let incarnations = sim
            .replicas
            .iter()
            .map(|replica| replica.metadata_incarnation)
            .fold(0u128, u128::wrapping_add);
        let liveness = (sim.crashed.len(), incarnations);
        if liveness != self.liveness {
            self.liveness = liveness;
            self.epoch += 1;
        }
    }

    pub(super) fn note_acknowledged(
        &mut self,
        request: &Message<RoutedRequestHeader>,
        reply: &Message<ReplyHeader>,
    ) {
        let base = if reply.body().is_empty() {
            None
        } else {
            SendMessagesResponse::decode_from(reply.body())
                .expect("a successful send reply must decode")
                .confirmations
                .first()
                .map(|entry| entry.base_offset)
        };
        let namespace = IggyNamespace::from_raw(request.header().group);
        let mut body = request.body();
        let metadata_len = body.get_u32_le() as usize;
        let batch =
            decode_batch_slice(&body[metadata_len..]).expect("the client sent a valid batch");
        let key = (namespace, reply.header().partition_incarnation);
        let observations = self.observations.entry(key).or_default();
        for message in &batch {
            let confirmation = base.map_or(Confirmation::MessageId(message.header.id), |base| {
                Confirmation::Offset(base + u64::from(message.header.offset_delta))
            });
            let sent = Served::new(message.header.id, message.payload);
            if let Some(previous) = observations.acknowledged.insert(confirmation, sent) {
                assert_eq!(
                    sent, previous,
                    "different sends acknowledged at {key:?} {confirmation:?}"
                );
            }
        }
    }

    pub(crate) fn note_built(&mut self, key: (u128, u64)) {
        self.built.insert(key, self.epoch);
    }

    pub(crate) fn forget(&mut self, key: (u128, u64)) {
        self.built.remove(&key);
    }

    pub(crate) fn forget_client(&mut self, client_id: u128) {
        self.built.retain(|&(owner, _), _| owner != client_id);
    }

    /// Record a served poll of `count` messages from `offset` as `group` or not.
    ///
    /// # Panics
    /// If the reply does not decode, serves more than `count` messages, serves a
    /// gap or starts past `offset`, or serves a message at an offset another poll
    /// of the same incarnation saw with different content.
    pub(crate) fn on_served(
        &mut self,
        key: (u128, u64),
        namespace: IggyNamespace,
        (offset, count, group): (u64, u32, bool),
        body: &[u8],
        seed: u64,
    ) {
        let epoch = self.built.remove(&key).unwrap_or(0);
        let response = PollMessagesResponse::decode(body).unwrap_or_else(|error| {
            panic!(
                "poll reply for {namespace:?} does not decode: {error:?} (client={}, \
                 request={}, seed={seed:#x})",
                key.0, key.1,
            )
        });
        if group && response.header.partition_id == iggy_common::RESYNC_REQUIRED_PARTITION_SENTINEL
        {
            self.stats.group_polls_fenced += 1;
            return;
        }
        let incarnation = response.header.context.incarnation;
        let mut next = offset;
        for message in response.messages {
            let message = message.unwrap_or_else(|error| {
                panic!(
                    "poll reply for {namespace:?} carries a malformed batch: {error:?} \
                     (client={}, request={}, seed={seed:#x})",
                    key.0, key.1,
                )
            });
            assert_eq!(
                message.offset, next,
                "poll of {namespace:?} from offset {offset} served offset {} where {next} \
                 was due (client={}, request={}, seed={seed:#x})",
                message.offset, key.0, key.1,
            );
            let served = Served::new(message.id, message.payload);
            let observations = self
                .observations
                .entry((namespace, incarnation))
                .or_default();
            if let Some(previous) = observations.served.insert(next, served) {
                assert_eq!(
                    previous, served,
                    "two polls of {namespace:?} incarnation {incarnation} disagree on offset \
                     {next} (client={}, request={}, seed={seed:#x})",
                    key.0, key.1,
                );
            }
            next += 1;
        }
        let served = next - offset;
        assert!(
            served <= u64::from(count),
            "poll of {namespace:?} asked for {count} message(s) and got {served} \
             (client={}, request={}, seed={seed:#x})",
            key.0,
            key.1,
        );
        if group {
            self.stats.group_polls_served += 1;
            let generation = response.header.context.owner_generation;
            if let Some(previous) = self
                .group_owners
                .insert((namespace, incarnation), generation)
                && previous != generation
            {
                self.stats.owner_changes += 1;
            }
        }
        if served == 0 {
            return;
        }
        self.stats.polls_served += 1;
        self.stats.messages_served += served;
        self.pending.push(PendingPoll {
            namespace,
            incarnation,
            end: next,
            epoch,
            client: key.0,
            request: key.1,
        });
    }

    /// Check every served poll against the committed prefixes of the live replicas.
    ///
    /// # Panics
    /// If no live replica of the served incarnation has committed a served message
    /// while no replica crashed or restarted since the poll was built: the server
    /// that answered is still live, so its own committed prefix must cover what it
    /// served.
    pub fn check_served(&mut self, sim: &Simulator, seed: u64) {
        self.observe_liveness(sim);
        for poll in std::mem::take(&mut self.pending) {
            let mut covered = false;
            for replica_idx in 0..sim.replica_count {
                if sim.is_crashed(replica_idx) {
                    continue;
                }
                let Some(partition) = hosted(sim, replica_idx, poll.namespace, poll.incarnation)
                else {
                    continue;
                };
                covered |= partition.offset_frontier() >= poll.end;
            }
            if covered {
                self.stats.polls_compared += 1;
                continue;
            }
            assert!(
                poll.epoch != self.epoch,
                "a poll of {:?} incarnation {} served offsets below {} that no live replica \
                 has committed (client={}, request={}, seed={seed:#x})",
                poll.namespace,
                poll.incarnation,
                poll.end,
                poll.client,
                poll.request,
            );
            self.stats.polls_deferred += 1;
        }
    }

    /// Compare acknowledged sends and served messages with every live copy of
    /// their partition incarnation after the drain. Local and remote segments
    /// supply the installed prefix and the journal supplies the unflushed tail.
    /// Local file reads include unsynced writes in the simulated page cache.
    ///
    /// # Panics
    /// If a replica lost an acknowledged message, committed different content
    /// at a served offset, or no live copy committed that offset.
    pub fn assert_served_committed(&mut self, sim: &Simulator, seed: u64) {
        self.assert_committed_data(sim, &[], seed);
    }
}

impl Observations {
    fn assert_committed(
        &self,
        namespace: IggyNamespace,
        incarnation: u64,
        logs: &[(u8, CommittedLog)],
        stats: &mut PollStats,
        seed: u64,
    ) {
        for (&confirmation, sent) in &self.acknowledged {
            for (replica, log) in logs {
                let committed = match confirmation {
                    Confirmation::Offset(offset) => log.messages.get(&offset),
                    Confirmation::MessageId(id) => log.messages.values().find(|msg| msg.id == id),
                };
                assert_eq!(
                    committed,
                    Some(sent),
                    "replica {replica} lost acknowledged data at {namespace:?} incarnation {incarnation} {confirmation:?} (seed={seed:#x})"
                );
            }
        }
        for (&offset, served) in &self.served {
            let mut matches = 0;
            let mut short = 0;
            for (replica_idx, log) in logs {
                if let Some(committed) = log.messages.get(&offset) {
                    assert_eq!(
                        committed, served,
                        "replica {replica_idx} committed other content at offset {offset} of \
                         {namespace:?} incarnation {incarnation} than a poll served \
                         (seed={seed:#x})",
                    );
                    matches += 1;
                } else if log.end <= offset {
                    short += 1;
                }
            }
            assert!(
                logs.is_empty() || short < logs.len(),
                "a poll served offset {offset} of {namespace:?} incarnation {incarnation}, \
                 but no live replica committed it (seed={seed:#x})",
            );
            if matches > 0 {
                stats.messages_compared_at_quiesce += 1;
            }
            if logs.is_empty() || matches < logs.len() {
                stats.messages_unverifiable_at_quiesce += 1;
            }
        }
    }
}

/// The partition `replica_idx` hosts for `namespace`, if it is `incarnation`.
fn hosted(
    sim: &Simulator,
    replica_idx: u8,
    namespace: IggyNamespace,
    incarnation: u64,
) -> Option<&SimPartition> {
    sim.replicas[usize::from(replica_idx)]
        .partition_shard(namespace)
        .plane
        .partitions()
        .peek_by_ns(&namespace)
        .filter(|partition| partition.created_revision() == incarnation)
}

/// The committed messages one replica holds for a namespace.
struct CommittedLog {
    incarnation: u64,
    applied_op: u64,
    messages: BTreeMap<u64, Served>,
    batches: BTreeMap<u64, u64>,
    /// One past the highest committed offset.
    end: u64,
}

impl CommittedLog {
    fn read(sim: &Simulator, replica_idx: u8, namespace: IggyNamespace, seed: u64) -> Option<Self> {
        let partition = sim.replicas[usize::from(replica_idx)]
            .partition_shard(namespace)
            .plane
            .partitions()
            .peek_by_ns(&namespace)?;
        let journal = &partition.log.journal().inner;
        let mut log = Self {
            incarnation: partition.created_revision(),
            applied_op: partition.consensus().commit_min(),
            messages: BTreeMap::new(),
            batches: BTreeMap::new(),
            end: 0,
        };
        log.read_segments(sim, replica_idx, namespace, partition, seed);
        for (op, header) in journal.repair_headers_in(1..=log.applied_op) {
            if header.operation != Operation::SendMessages {
                continue;
            }
            let Some(entry) = journal.repair_entry(op) else {
                continue;
            };
            let batch = decode_prepare_batch(entry.as_slice()).unwrap_or_else(|error| {
                panic!(
                    "replica {replica_idx} holds committed op {op} of {namespace:?} whose batch \
                     does not decode: {error:?} (seed={seed:#x})"
                )
            });
            if let Some(placement) = batch.placement {
                log.record_placed(
                    sim,
                    replica_idx,
                    namespace,
                    partition,
                    &PlacedBatch::new(batch.header, placement),
                    seed,
                );
            } else {
                let blob = &entry.as_slice()[PREPARE_SPLIT_POINT..header.size as usize];
                log.record_batch(
                    &BatchRef::new(batch.header, blob),
                    replica_idx,
                    namespace,
                    seed,
                );
            }
        }
        assert_eq!(
            log.end,
            partition.offset_frontier(),
            "replica {replica_idx} data differs from its applied offset frontier at {namespace:?} (seed={seed:#x})"
        );
        Some(log)
    }

    fn record_batch(
        &mut self,
        batch: &BatchRef<'_>,
        replica: u8,
        namespace: IggyNamespace,
        seed: u64,
    ) {
        let base = batch.header.base_offset;
        if let Some(digest) = self.batches.insert(base, batch.header.batch_checksum) {
            assert_eq!(
                digest, batch.header.batch_checksum,
                "replica {replica} journal and segment disagree at {namespace:?} offset {base} (seed={seed:#x})"
            );
        }
        for message in batch {
            let offset = base + u64::from(message.header.offset_delta);
            let value = Served::new(message.header.id, message.payload);
            if let Some(previous) = self.messages.insert(offset, value) {
                assert_eq!(
                    value, previous,
                    "replica {replica} holds different data at {namespace:?} offset {offset} (seed={seed:#x})"
                );
            }
            self.end = self.end.max(offset + 1);
        }
    }
}
