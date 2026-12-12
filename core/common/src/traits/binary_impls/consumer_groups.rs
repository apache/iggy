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

use crate::traits::binary_auth::fail_if_not_authenticated;
use crate::traits::binary_impls::messages::synced_group_assignment;
use crate::wire_conversions::{identifier_to_wire, page_from_wire};
use crate::{
    BinaryClient, ConsumerGroup, ConsumerGroupAssignment, ConsumerGroupClient,
    ConsumerGroupDetails, Identifier, IggyError, NamedPageQuery, Page,
};
use bytes::Bytes;
use iggy_binary_protocol::WireName;
use iggy_binary_protocol::codec::WireEncode;
use iggy_binary_protocol::codes::{
    CREATE_CONSUMER_GROUP_CODE, DELETE_CONSUMER_GROUP_CODE, GET_CONSUMER_GROUP_CODE,
    GET_CONSUMER_GROUPS_CODE, JOIN_CONSUMER_GROUP_CODE, LEAVE_CONSUMER_GROUP_CODE,
};
use iggy_binary_protocol::primitives::page::WirePageQuery;
use iggy_binary_protocol::requests::consumer_groups::{
    CreateConsumerGroupRequest, DeleteConsumerGroupRequest, GetConsumerGroupRequest,
    GetConsumerGroupsRequest, JoinConsumerGroupRequest, LeaveConsumerGroupRequest,
};
use iggy_binary_protocol::responses::PageResponse;
use iggy_binary_protocol::responses::consumer_groups::ConsumerGroupResponse;
use iggy_binary_protocol::responses::consumer_groups::get_consumer_group::ConsumerGroupDetailsResponse;

#[async_trait::async_trait]
impl<B: BinaryClient> ConsumerGroupClient for B {
    async fn get_consumer_group(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        group_id: &Identifier,
    ) -> Result<Option<ConsumerGroupDetails>, IggyError> {
        fail_if_not_authenticated(self).await?;
        let wire_stream_id = identifier_to_wire(stream_id)?;
        let wire_topic_id = identifier_to_wire(topic_id)?;
        let wire_group_id = identifier_to_wire(group_id)?;
        let response = self
            .send_raw_with_response(
                GET_CONSUMER_GROUP_CODE,
                GetConsumerGroupRequest {
                    stream_id: wire_stream_id,
                    topic_id: wire_topic_id,
                    group_id: wire_group_id,
                }
                .to_bytes(),
            )
            .await?;
        if response.is_empty() {
            return Ok(None);
        }
        let wire_resp = super::decode_response::<ConsumerGroupDetailsResponse>(&response)?;
        Ok(Some(ConsumerGroupDetails::from(wire_resp)))
    }

    async fn get_consumer_groups(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
    ) -> Result<Vec<ConsumerGroup>, IggyError> {
        super::read_whole_list(self, |query| async move {
            self.get_consumer_groups_page(stream_id, topic_id, &query)
                .await
        })
        .await
    }

    async fn get_consumer_groups_page(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        query: &NamedPageQuery,
    ) -> Result<Page<ConsumerGroup>, IggyError> {
        fail_if_not_authenticated(self).await?;
        let request = GetConsumerGroupsRequest {
            stream_id: identifier_to_wire(stream_id)?,
            topic_id: identifier_to_wire(topic_id)?,
            page: WirePageQuery::try_from(query)?,
        };
        let response = self
            .send_raw_with_response(GET_CONSUMER_GROUPS_CODE, request.to_bytes())
            .await?;
        let page = super::decode_response::<PageResponse<ConsumerGroupResponse>>(&response)?;
        page_from_wire(page, |group| Ok(ConsumerGroup::from(group)))
    }

    async fn create_consumer_group(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        name: &str,
    ) -> Result<ConsumerGroupDetails, IggyError> {
        fail_if_not_authenticated(self).await?;
        let wire_stream_id = identifier_to_wire(stream_id)?;
        let wire_topic_id = identifier_to_wire(topic_id)?;
        let wire_name = WireName::new(name).map_err(|_| IggyError::InvalidFormat)?;
        let response = self
            .send_raw_with_response(
                CREATE_CONSUMER_GROUP_CODE,
                CreateConsumerGroupRequest {
                    stream_id: wire_stream_id,
                    topic_id: wire_topic_id,
                    name: wire_name,
                }
                .to_bytes(),
            )
            .await?;
        let wire_resp = super::decode_response::<ConsumerGroupDetailsResponse>(&response)?;
        Ok(ConsumerGroupDetails::from(wire_resp))
    }

    async fn delete_consumer_group(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        group_id: &Identifier,
    ) -> Result<(), IggyError> {
        fail_if_not_authenticated(self).await?;
        let wire_stream_id = identifier_to_wire(stream_id)?;
        let wire_topic_id = identifier_to_wire(topic_id)?;
        let wire_group_id = identifier_to_wire(group_id)?;
        let _: Bytes = self
            .send_raw_with_response(
                DELETE_CONSUMER_GROUP_CODE,
                DeleteConsumerGroupRequest {
                    stream_id: wire_stream_id,
                    topic_id: wire_topic_id,
                    group_id: wire_group_id,
                }
                .to_bytes(),
            )
            .await?;
        Ok(())
    }

    async fn join_consumer_group(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        group_id: &Identifier,
    ) -> Result<(), IggyError> {
        fail_if_not_authenticated(self).await?;
        let wire_stream_id = identifier_to_wire(stream_id)?;
        let wire_topic_id = identifier_to_wire(topic_id)?;
        let wire_group_id = identifier_to_wire(group_id)?;
        let _: Bytes = self
            .send_raw_with_response(
                JOIN_CONSUMER_GROUP_CODE,
                JoinConsumerGroupRequest {
                    stream_id: wire_stream_id,
                    topic_id: wire_topic_id,
                    group_id: wire_group_id,
                }
                .to_bytes(),
            )
            .await?;
        // Joining changes this member's assignment (and the group generation);
        // drop any cached assignment so the next group poll re-syncs. Key
        // format matches `binary_impls::messages::group_cache_key`.
        self.consumer_group_state()
            .invalidate_assignment(&format!("{stream_id}|{topic_id}|{group_id}"));
        Ok(())
    }

    async fn leave_consumer_group(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        group_id: &Identifier,
    ) -> Result<(), IggyError> {
        fail_if_not_authenticated(self).await?;
        let wire_stream_id = identifier_to_wire(stream_id)?;
        let wire_topic_id = identifier_to_wire(topic_id)?;
        let wire_group_id = identifier_to_wire(group_id)?;
        let _: Bytes = self
            .send_raw_with_response(
                LEAVE_CONSUMER_GROUP_CODE,
                LeaveConsumerGroupRequest {
                    stream_id: wire_stream_id,
                    topic_id: wire_topic_id,
                    group_id: wire_group_id,
                }
                .to_bytes(),
            )
            .await?;
        {
            let key = format!("{stream_id}|{topic_id}|{group_id}");
            self.consumer_group_state().invalidate_assignment(&key);
            // Stop the heartbeat from re-syncing a group we left.
            self.consumer_group_state().deregister_group(&key);
        }
        Ok(())
    }

    async fn sync_consumer_group(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        group_id: &Identifier,
    ) -> Result<Option<ConsumerGroupAssignment>, IggyError> {
        fail_if_not_authenticated(self).await?;
        // What the sync put in the cache that group polls read, so the answer and the next poll
        // agree, and an answer of a replaced session is never returned.
        let synced = synced_group_assignment(self, stream_id, topic_id, group_id).await?;
        Ok(synced.map(|(generation, mut partitions)| {
            partitions.sort_unstable();
            ConsumerGroupAssignment {
                generation,
                partitions,
            }
        }))
    }
}
