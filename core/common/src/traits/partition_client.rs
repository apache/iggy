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

use crate::{Identifier, IggyError, Page, PageQuery, Partition};
use async_trait::async_trait;

/// This trait defines the methods to interact with the partition module.
#[async_trait]
#[whichever::dispatchable]
pub trait PartitionClient {
    /// Create new N partitions for a topic by unique ID or name.
    ///
    /// For example, given a topic with 3 partitions, if you create 2 partitions, the topic will have 5 partitions (from 1 to 5).
    ///
    /// Authentication is required, and the permission to manage the partitions.
    ///
    /// A topic created with `PartitionResizePolicy::Fixed` rejects resizing
    /// with `IggyError::PartitionResizeDisabled`. HTTP reports `HttpResponseError`.
    /// Mutable and `GrowOnly` topics do not guarantee per-key ordering across
    /// layouts or move existing messages to new partitions.
    ///
    /// If the new partitions would take the node past `[metadata]
    /// partitions_max`, a binary transport returns
    /// `IggyError::PartitionsLimitReached`. `HttpClient` returns
    /// `IggyError::HttpResponseError` instead.
    async fn create_partitions(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        partitions_count: u32,
    ) -> Result<(), IggyError>;
    /// Delete last N partitions for a topic by unique ID or name.
    ///
    /// For example, given a topic with 5 partitions, if you delete 2 partitions, the topic will have 3 partitions left (from 1 to 3).
    ///
    /// Authentication is required, and the permission to manage the partitions.
    /// Topics created with `PartitionResizePolicy::Fixed` or `GrowOnly`, which
    /// every geo topic has, reject this operation with
    /// `IggyError::PartitionResizeDisabled`. HTTP reports `HttpResponseError`.
    async fn delete_partitions(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        partitions_count: u32,
    ) -> Result<(), IggyError>;
    /// One page of the partitions of a topic, in id order. Read the next page
    /// with [`PageQuery::next`] until the page has no `next`. Partition ids
    /// follow creation, so `PageOrder::Created` walks in id order too.
    ///
    /// Authentication is required, and the permission to read the topic.
    async fn get_partitions_page(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        query: &PageQuery,
    ) -> Result<Page<Partition>, IggyError>;
}
