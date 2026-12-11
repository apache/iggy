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

use crate::prelude::IggyClient;
use async_dropper::AsyncDrop;
use async_trait::async_trait;
use iggy_common::{
    ConsumerGroup, ConsumerGroupAssignment, ConsumerGroupDetails, Identifier, IggyError,
    NamedPageQuery, Page, locking::IggyRwLockFn,
};
use iggy_common::{ConsumerGroupClient, UserClient};

#[async_trait]
impl ConsumerGroupClient for IggyClient {
    async fn get_consumer_group(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        group_id: &Identifier,
    ) -> Result<Option<ConsumerGroupDetails>, IggyError> {
        super::with_client!(self, client => client.get_consumer_group(stream_id, topic_id, group_id).await)
    }

    async fn get_consumer_groups(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
    ) -> Result<Vec<ConsumerGroup>, IggyError> {
        super::with_client!(self, client => client.get_consumer_groups(stream_id, topic_id).await)
    }

    async fn get_consumer_groups_page(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        query: &NamedPageQuery,
    ) -> Result<Page<ConsumerGroup>, IggyError> {
        super::with_client!(self, client => client.get_consumer_groups_page(stream_id, topic_id, query).await)
    }

    async fn create_consumer_group(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        name: &str,
    ) -> Result<ConsumerGroupDetails, IggyError> {
        super::with_client!(self, client => client.create_consumer_group(stream_id, topic_id, name).await)
    }

    async fn delete_consumer_group(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        group_id: &Identifier,
    ) -> Result<(), IggyError> {
        super::with_client!(self, client => client.delete_consumer_group(stream_id, topic_id, group_id).await)
    }

    async fn join_consumer_group(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        group_id: &Identifier,
    ) -> Result<(), IggyError> {
        super::with_client!(self, client => client.join_consumer_group(stream_id, topic_id, group_id).await)
    }

    async fn leave_consumer_group(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        group_id: &Identifier,
    ) -> Result<(), IggyError> {
        super::with_client!(self, client => client.leave_consumer_group(stream_id, topic_id, group_id).await)
    }

    async fn sync_consumer_group(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        group_id: &Identifier,
    ) -> Result<Option<ConsumerGroupAssignment>, IggyError> {
        super::with_client!(self, client => client.sync_consumer_group(stream_id, topic_id, group_id).await)
    }
}

#[async_trait]
impl AsyncDrop for IggyClient {
    async fn async_drop(&mut self) {
        // A drop has no caller to report a failed logout to.
        let _: Option<()> = super::with_client!(self, client => client.logout_user().await).ok();
    }
}
