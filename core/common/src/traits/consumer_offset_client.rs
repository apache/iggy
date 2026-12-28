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

use crate::{Checkpoint, Consumer, ConsumerOffsetInfo, Identifier, IggyError};
use async_trait::async_trait;

/// This trait defines the methods to interact with the consumer offset module.
///
/// The HTTP transport cannot name a consumer kind, so every method refuses a
/// [`ConsumerKind::ExternalGroup`](crate::ConsumerKind::ExternalGroup) consumer with
/// [`IggyError::FeatureUnavailable`] there.
///
/// Binary clients cache the route of an offset write with the partition context it reported.
/// After another client deletes and recreates the partition, a write without a caller context
/// ([`Self::store_consumer_offset`], [`Self::delete_consumer_offset`]) can fail once with
/// [`IggyError::HistoryUnavailable`] (87), or with [`IggyError::ConsumerGroupPartitionNotOwned`]
/// (5009) for a consumer group. The failed route is dropped, so the next call routes again and
/// takes the new context. [`Self::store_consumer_position`] and [`Self::delete_consumer_position`]
/// carry the caller's context, so they keep getting the refusal for that context.
///
/// The server refuses incarnation 0, which names no history. So a client sends a checkpoint with
/// a zero context as a write without a context. A binary client gives any other context with
/// incarnation 0 the incarnation of the route at the first attempt and keeps its owner and op,
/// and every retry and replay names that history. HTTP has no route, so it sends such a context
/// of [`Self::store_consumer_position`] as it is, and the server refuses it.
#[async_trait]
#[whichever::dispatchable]
pub trait ConsumerOffsetClient {
    /// Commit a checkpoint without substituting a newer incarnation or owner for the ones that
    /// it names. A binary client fills incarnation 0 from the route, see the trait docs.
    /// Authentication and permission to poll messages are required.
    /// Returns [`IggyError::HistoryUnavailable`] (87) for a deleted or replaced incarnation,
    /// [`IggyError::ConsumerGroupPartitionNotOwned`] (5009) for a lost owner,
    /// or [`IggyError::TooManyConsumerOffsets`] (3024) at the new-key limit.
    /// On geo and shadow partitions, a quorum store waiting for upload can return 3024 before admission if the fixed table of 4,096 positions per kind has no free slot, or after a local commit if the table fills before publication. `NoAck` stores and stores with uploads disabled can still commit locally when that table is full.
    /// During adoption or binding, retry [`IggyError::TransientNotAccepted`] (58) with the same request ID.
    async fn store_consumer_position(
        &self,
        consumer: &Consumer,
        stream_id: &Identifier,
        topic_id: &Identifier,
        checkpoint: &Checkpoint,
    ) -> Result<(), IggyError>;

    /// Store the consumer offset for a specific consumer or consumer group for the given stream and topic by unique IDs or names.
    ///
    /// Authentication is required, and the permission to poll the messages.
    /// A new key at the per-partition limit returns [`IggyError::TooManyConsumerOffsets`] (3024).
    /// On geo and shadow partitions, a quorum store waiting for upload can return 3024 before admission if the fixed table of 4,096 positions per kind has no free slot, or after a local commit if the table fills before publication. `NoAck` stores and stores with uploads disabled can still commit locally when that table is full.
    /// During adoption or binding, retry [`IggyError::TransientNotAccepted`] (58) with the same request ID.
    async fn store_consumer_offset(
        &self,
        consumer: &Consumer,
        stream_id: &Identifier,
        topic_id: &Identifier,
        partition_id: Option<u32>,
        offset: u64,
    ) -> Result<(), IggyError>;
    /// Get the consumer offset for a specific consumer or consumer group for the given stream and topic by unique IDs or names.
    ///
    /// Authentication is required, and the permission to poll the messages.
    /// An absent offset key returns `Ok(None)` when its stream, topic, and consumer group resolve.
    /// A replica unable to admit the request returns [`IggyError::TransientNotAccepted`].
    /// A named external group can return an adopted offset before the group exists locally.
    /// A local auto-commit cursor can be visible before its durable store commits.
    /// In a cluster the node the client is connected to answers from its own replica of the partition.
    /// That replica can be a backup that lags the partition's primary, so a read right after a store can return the previous offset.
    async fn get_consumer_offset(
        &self,
        consumer: &Consumer,
        stream_id: &Identifier,
        topic_id: &Identifier,
        partition_id: Option<u32>,
    ) -> Result<Option<ConsumerOffsetInfo>, IggyError>;
    /// Delete the consumer offset for a specific consumer or consumer group for the given stream and topic by unique IDs or names.
    ///
    /// Authentication is required, and the permission to poll the messages.
    /// A missing durable key returns [`IggyError::ConsumerOffsetNotFound`] (3021), except on a
    /// geo or shadow partition where the consumer holds an offset adopted from another datacenter,
    /// in which case the delete resets that adopted position instead.
    /// Missing numeric and named groups return codes 5000 and 5003 respectively.
    /// A replica unable to admit the request returns [`IggyError::TransientNotAccepted`].
    /// Deletion does not allocate a new key and is allowed at the offset limit.
    /// For an adopted external offset, create the named group locally before deleting its offset. A missing group name returns [`IggyError::ConsumerGroupNameNotFound`] (5003). During adoption or binding, retry [`IggyError::TransientNotAccepted`] (58) with the same request ID.
    async fn delete_consumer_offset(
        &self,
        consumer: &Consumer,
        stream_id: &Identifier,
        topic_id: &Identifier,
        partition_id: Option<u32>,
    ) -> Result<(), IggyError>;

    /// Delete the offset of the partition of a checkpoint without substituting a newer
    /// incarnation or owner for the ones that it names. A binary client fills incarnation 0
    /// from the route, see the trait docs. The offset of the checkpoint is not used.
    /// Authentication and permission to poll messages are required.
    /// Returns [`IggyError::HistoryUnavailable`] (87) for a deleted or replaced incarnation,
    /// [`IggyError::ConsumerGroupPartitionNotOwned`] (5009) for a lost owner,
    /// or [`IggyError::ConsumerOffsetNotFound`] (3021) for a missing key (except on a geo or
    /// shadow partition where the consumer holds an offset adopted from another datacenter, in
    /// which case the delete resets that adopted position instead).
    /// HTTP cannot send a context with a delete, so there the server deletes the offset of
    /// the incarnation that it holds.
    /// For an adopted external offset, create the named group locally before deleting its offset. A missing group name returns [`IggyError::ConsumerGroupNameNotFound`] (5003). During adoption or binding, retry [`IggyError::TransientNotAccepted`] (58) with the same request ID.
    async fn delete_consumer_position(
        &self,
        consumer: &Consumer,
        stream_id: &Identifier,
        topic_id: &Identifier,
        checkpoint: &Checkpoint,
    ) -> Result<(), IggyError>;
}
