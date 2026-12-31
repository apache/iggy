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

//! The partition that a background worker writes a batch to, as the producer tells it before
//! the write, and the batch that comes back when that partition is gone.

use super::{ProducerCore, SendTarget};
use crate::client_wrappers::client_wrapper::ClientWrapper;
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use iggy_common::locking::{IggyRwLock, IggyRwLockFn};
use iggy_common::{
    BinaryOperationLineage, Identifier, IdleRoute, IggyError, IggyMessage, Partitioning,
    PartitioningKind, RoutedCount, SendTransforms, binary_operation_deadline,
    binary_operation_lineage, with_binary_deadline, with_binary_lineage,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tokio::time::timeout_at;

/// The messages of one write to a partition, which can come back unwritten in a
/// [`PartitionSendError::Missing`].
#[derive(Debug)]
pub struct PartitionBatch {
    messages: Vec<IggyMessage>,
    transforms: Option<SendTransforms>,
}

/// Why [`ProducerCoreBackend::send_to_partition`] did not write a batch.
///
/// [`ProducerCoreBackend::send_to_partition`]: super::ProducerCoreBackend::send_to_partition
#[derive(Debug)]
#[non_exhaustive]
pub enum PartitionSendError {
    /// The batch failed for good. An [`IggyError::ProducerSendFailed`] holds its messages.
    Failed(IggyError),
    /// The partition is missing or its history changed. The refusal proves the batch was
    /// unwritten. The worker asks
    /// [`ProducerCoreBackend::retarget_partition`](super::ProducerCoreBackend::retarget_partition)
    /// for that one and keeps the order of the batches that wait for it.
    Missing {
        /// The batch that the send took.
        batch: PartitionBatch,
        /// What the batch fails with when no other partition takes it. The worker puts the
        /// messages of the batch in place of the `failed` ones of an
        /// [`IggyError::ProducerSendFailed`].
        error: IggyError,
    },
}

type CountLookup = Shared<BoxFuture<'static, Result<u32, IggyError>>>;

/// The partition count lookups in flight, one per topic or route, and per sign-in. The batches
/// that a worker targets together share them, so a cold cache costs one lookup per topic.
#[derive(Default)]
pub(super) struct CountLookups(Mutex<HashMap<CountKey, CountLookup>>);

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CountKey {
    stream: Identifier,
    topic: Identifier,
    /// Whether a partition of the topic went missing first. A lookup from before that can still
    /// count it.
    fresh: bool,
    /// The route that the lookup asks for instead of the topic details.
    idle: Option<IdleRoute>,
    /// The sign-in that the lookup belongs to. It fails once another one replaces that.
    lineage: Option<BinaryOperationLineage>,
}

impl PartitionBatch {
    pub(crate) const fn new(messages: Vec<IggyMessage>) -> Self {
        Self::resumed(messages, None)
    }

    /// Messages that an earlier write left with `transforms`, `None` when there was none.
    pub(crate) const fn resumed(
        messages: Vec<IggyMessage>,
        transforms: Option<SendTransforms>,
    ) -> Self {
        Self {
            messages,
            transforms,
        }
    }

    /// The messages of the batch.
    #[must_use]
    pub fn messages(&self) -> &[IggyMessage] {
        &self.messages
    }

    /// Takes the messages out. A batch that is taken apart cannot come back in
    /// [`PartitionSendError::Missing`].
    #[must_use]
    pub fn into_messages(self) -> Vec<IggyMessage> {
        self.messages
    }

    pub(crate) fn into_parts(self) -> (Vec<IggyMessage>, Option<SendTransforms>) {
        (self.messages, self.transforms)
    }
}

impl PartitionSendError {
    pub(super) fn into_error(self) -> IggyError {
        match self {
            Self::Failed(error) => error,
            Self::Missing { batch, error } => error_with_messages(error, batch.messages),
        }
    }
}

impl From<IggyError> for PartitionSendError {
    fn from(error: IggyError) -> Self {
        Self::Failed(error)
    }
}

/// `error` with `messages` as the failed ones, when it is one that names them.
pub fn error_with_messages(error: IggyError, messages: Vec<IggyMessage>) -> IggyError {
    if let IggyError::ProducerSendFailed {
        cause,
        uncertain,
        committed,
        stream_name,
        topic_name,
        ..
    } = error
    {
        IggyError::ProducerSendFailed {
            cause,
            failed: Arc::new(messages),
            uncertain,
            committed,
            stream_name,
            topic_name,
        }
    } else {
        error
    }
}

impl ProducerCore {
    /// See [`ProducerCoreBackend::target_partition`](super::ProducerCoreBackend::target_partition).
    /// A lookup that fails for good fails the batch: the send would only ask the same again, and
    /// at a shutdown that takes another operation deadline.
    pub(super) async fn target(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        msgs: &[IggyMessage],
        partitioning: Option<Arc<Partitioning>>,
    ) -> Result<SendTarget, IggyError> {
        if let Some(partitioner) = &self.partitioner {
            // The partitioner sees the encrypted messages, which exist only once the send
            // encrypts them, so its pick is left to the send.
            if self.encryptor.is_some() {
                return Ok(SendTarget::Unknown);
            }
            return partitioner
                .calculate_partition_id(stream, topic, msgs)
                .map(SendTarget::Partition)
                .map_err(|error| self.make_failed_error(error, Vec::new(), 0, Vec::new()));
        }
        let partitioning = self.configured_partitioning(partitioning);
        if partitioning.kind == PartitioningKind::PartitionId {
            return Ok(explicit_partition(&partitioning)
                .map_or(SendTarget::Unknown, SendTarget::Partition));
        }
        match self
            .settled_target(stream, topic, &partitioning, false)
            .await
        {
            // Over HTTP the server picks the partition.
            Err(IggyError::FeatureUnavailable) => Ok(SendTarget::Unknown),
            target => {
                target.map_err(|error| self.make_failed_error(error, Vec::new(), 0, Vec::new()))
            }
        }
    }

    /// See [`ProducerCoreBackend::retarget_partition`](super::ProducerCoreBackend::retarget_partition).
    /// Never [`SendTarget::Unknown`] for a balanced or keyed batch: a send that picks the
    /// partition itself would transform the messages of an earlier write again.
    pub(super) async fn retarget(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        msgs: &[IggyMessage],
        partitioning: Option<Arc<Partitioning>>,
    ) -> Result<SendTarget, IggyError> {
        let counted = self.configured_partitioning(partitioning.clone());
        if self.partitioner.is_some() || counted.kind == PartitioningKind::PartitionId {
            return self.target(stream, topic, msgs, partitioning).await;
        }
        self.settled_target(stream, topic, &counted, true)
            .await
            .map_err(|error| self.make_failed_error(error, Vec::new(), 0, Vec::new()))
    }

    /// See [`ProducerCoreBackend::preferred_partitions`](super::ProducerCoreBackend::preferred_partitions).
    pub(super) async fn preferred_send_partitions(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        partitions_count: u32,
    ) -> Arc<[u32]> {
        let preferred = async {
            crate::clients::with_client!(self, client => {
                Ok::<_, IggyError>(
                    client
                        .preferred_send_partitions(stream, topic, partitions_count)
                        .await,
                )
            })
        };
        // A client that is not free in time picks as one without a rack would.
        preferred
            .await
            .ok()
            .flatten()
            .unwrap_or_else(|| Arc::from([]))
    }

    /// [`Self::counted_target`], asked again after each refusal until the write retries end.
    async fn settled_target(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        partitioning: &Partitioning,
        fresh: bool,
    ) -> Result<SendTarget, IggyError> {
        let mut retry = 0_u32;
        loop {
            match self
                .counted_target(stream, topic, partitioning, fresh)
                .await
            {
                Err(error)
                    if self.wrote_nothing(&error) && self.pause_before_rewrite(retry).await =>
                {
                    retry = retry.saturating_add(1);
                }
                result => return result,
            }
        }
    }

    /// The target of a balanced or keyed `partitioning`.
    async fn counted_target(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        partitioning: &Partitioning,
        fresh: bool,
    ) -> Result<SendTarget, IggyError> {
        let routed = if fresh {
            RoutedCount::Unknown
        } else {
            crate::clients::with_client!(self, client => {
                client.routed_partition_count(stream, topic, partitioning).await
            })?
        };
        let partitions_count = match routed {
            RoutedCount::Known(count) => count,
            RoutedCount::Idle(route) => {
                self.look_up_partitions_count(stream, topic, fresh, Some(route))
                    .await?
            }
            RoutedCount::Unknown => {
                self.look_up_partitions_count(stream, topic, fresh, None)
                    .await?
            }
        };
        let partition_id = crate::clients::with_client!(self, client => {
            client
                .select_counted_partition(stream, topic, partitioning, partitions_count)
                .await
        })?;
        Ok(if partitioning.kind == PartitioningKind::Balanced {
            SendTarget::Picked {
                partition_id,
                partitions_count,
            }
        } else {
            SendTarget::Keyed {
                partition_id,
                partitions_count,
            }
        })
    }

    /// Asks for the partition count of the topic, in one lookup for all that overlap.
    async fn look_up_partitions_count(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        fresh: bool,
        idle: Option<IdleRoute>,
    ) -> Result<u32, IggyError> {
        let key = CountKey {
            stream: stream.clone(),
            topic: topic.clone(),
            fresh,
            idle,
            lineage: binary_operation_lineage(),
        };
        let lookup = self
            .count_lookups
            .join(&key, || count_lookup(self.client.clone(), key.clone()));
        let count = lookup.clone().await;
        self.count_lookups.forget(&key, &lookup);
        if matches!(
            count,
            Err(IggyError::StreamIdNotFound(..)
                | IggyError::StreamNameNotFound(..)
                | IggyError::TopicIdNotFound(..)
                | IggyError::TopicNameNotFound(..))
        ) {
            self.topic_orders.invalidate(stream, topic);
        }
        count
    }
}

impl CountLookups {
    /// The lookup in flight for `key`, else a new one from `lookup`. A lookup that ended is not
    /// joined, so its count is never reused.
    fn join(&self, key: &CountKey, lookup: impl FnOnce() -> CountLookup) -> CountLookup {
        let mut lookups = self.lookups();
        match lookups.get(key) {
            Some(running) if running.peek().is_none() => running.clone(),
            _ => {
                let lookup = lookup();
                let _: Option<CountLookup> = lookups.insert(key.clone(), lookup.clone());
                lookup
            }
        }
    }

    fn forget(&self, key: &CountKey, lookup: &CountLookup) {
        let mut lookups = self.lookups();
        if lookups
            .get(key)
            .is_some_and(|running| running.ptr_eq(lookup))
        {
            let _: Option<CountLookup> = lookups.remove(key);
        }
    }

    fn lookups(&self) -> MutexGuard<'_, HashMap<CountKey, CountLookup>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn count_lookup(client: IggyRwLock<ClientWrapper>, key: CountKey) -> CountLookup {
    with_binary_lineage(key.lineage, async move {
        let deadline = binary_operation_deadline();
        with_binary_deadline(deadline, async {
            let client = timeout_at(deadline, client.read())
                .await
                .map_err(|_| IggyError::TransientNotAccepted)?;
            client
                .look_up_partition_count(&key.stream, &key.topic, key.idle)
                .await
        })
        .await
    })
    .boxed()
    .shared()
}

/// The partition that an explicit `partitioning` names.
pub(super) fn explicit_partition(partitioning: &Partitioning) -> Option<u32> {
    partitioning
        .value
        .get(..4)
        .and_then(|bytes| bytes.try_into().ok())
        .map(u32::from_le_bytes)
}
