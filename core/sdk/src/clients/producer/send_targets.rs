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
//! the write.

use super::{ProducerCore, SendTarget};
use crate::client_wrappers::client_wrapper::ClientWrapper;
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use iggy_common::locking::{IggyRwLock, IggyRwLockFn};
use iggy_common::{
    Identifier, IggyError, IggyMessage, Partitioning, PartitioningKind, binary_operation_deadline,
    with_binary_deadline,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tokio::time::timeout_at;

type CountLookup = Shared<BoxFuture<'static, Result<u32, IggyError>>>;

/// The partition count lookups in flight, one per topic. The batches that a worker targets
/// together share them, so a cold cache costs one lookup per topic.
#[derive(Default)]
pub(super) struct CountLookups(Mutex<HashMap<(Identifier, Identifier), CountLookup>>);

impl ProducerCore {
    /// See [`ProducerCoreBackend::target_partition`](super::ProducerCoreBackend::target_partition).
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
        let Ok(partitions_count) = self.partitions_count(stream, topic).await else {
            return Ok(SendTarget::Unknown);
        };
        let selected = crate::clients::with_client!(self, client => {
            client
                .select_counted_partition(stream, topic, &partitioning, partitions_count)
                .await
        });
        Ok(match selected {
            Ok(partition_id) if partitioning.kind == PartitioningKind::Balanced => {
                SendTarget::Picked {
                    partition_id,
                    partitions_count,
                }
            }
            Ok(partition_id) => SendTarget::Keyed {
                partition_id,
                partitions_count,
            },
            Err(_) => SendTarget::Unknown,
        })
    }

    /// The partition count of the topic, which lookups that overlap share.
    async fn partitions_count(
        &self,
        stream: &Identifier,
        topic: &Identifier,
    ) -> Result<u32, IggyError> {
        let key = (stream.clone(), topic.clone());
        let lookup = self
            .count_lookups
            .join(&key, || count_lookup(self.client.clone(), key.clone()));
        let count = lookup.clone().await;
        self.count_lookups.forget(&key, &lookup);
        count
    }
}

impl CountLookups {
    /// The lookup in flight for `key`, else a new one from `lookup`. A lookup that ended is not
    /// joined, so its count is never reused.
    fn join(
        &self,
        key: &(Identifier, Identifier),
        lookup: impl FnOnce() -> CountLookup,
    ) -> CountLookup {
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

    fn forget(&self, key: &(Identifier, Identifier), lookup: &CountLookup) {
        let mut lookups = self.lookups();
        if lookups
            .get(key)
            .is_some_and(|running| running.ptr_eq(lookup))
        {
            let _: Option<CountLookup> = lookups.remove(key);
        }
    }

    fn lookups(&self) -> MutexGuard<'_, HashMap<(Identifier, Identifier), CountLookup>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn count_lookup(client: IggyRwLock<ClientWrapper>, key: (Identifier, Identifier)) -> CountLookup {
    async move {
        let (stream, topic) = key;
        let deadline = binary_operation_deadline();
        with_binary_deadline(deadline, async {
            let client = timeout_at(deadline, client.read())
                .await
                .map_err(|_| IggyError::TransientNotAccepted)?;
            client.send_partition_count(&stream, &topic).await
        })
        .await
    }
    .boxed()
    .shared()
}

/// The partition that an explicit `partitioning` names.
fn explicit_partition(partitioning: &Partitioning) -> Option<u32> {
    partitioning
        .value
        .get(..4)
        .and_then(|bytes| bytes.try_into().ok())
        .map(u32::from_le_bytes)
}
