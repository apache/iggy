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
use crate::wire_conversions::{identifier_to_wire, page_from_wire};
use crate::{
    BinaryClient, DEFAULT_PARTITIONS_COUNT, Identifier, IggyError, NamedPageQuery, Page, Topic,
    TopicClient, TopicCreateOptions, TopicDetails, TopicUpdateOptions,
};
use bytes::Bytes;
use iggy_binary_protocol::WireName;
use iggy_binary_protocol::codec::WireEncode;
use iggy_binary_protocol::codes::{
    CREATE_TOPIC_CODE, DELETE_TOPIC_CODE, GET_TOPIC_CODE, GET_TOPICS_CODE,
};
use iggy_binary_protocol::primitives::page::WirePageQuery;
use iggy_binary_protocol::requests::system::ResourceTarget;
use iggy_binary_protocol::requests::topics::{
    CreateTopicRequest, DeleteTopicRequest, GetTopicRequest, GetTopicsRequest,
};
use iggy_binary_protocol::responses::PageResponse;
use iggy_binary_protocol::responses::streams::TopicResponse;
use iggy_binary_protocol::responses::topics::get_topic::GetTopicResponse;

#[async_trait::async_trait]
impl<B: BinaryClient> TopicClient for B {
    async fn get_topic(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
    ) -> Result<Option<TopicDetails>, IggyError> {
        fail_if_not_authenticated(self).await?;
        let wire_stream_id = identifier_to_wire(stream_id)?;
        let wire_topic_id = identifier_to_wire(topic_id)?;
        let response = self
            .send_raw_with_response(
                GET_TOPIC_CODE,
                GetTopicRequest {
                    stream_id: wire_stream_id,
                    topic_id: wire_topic_id,
                }
                .to_bytes(),
            )
            .await?;
        if response.is_empty() {
            return Ok(None);
        }
        let wire_resp = super::decode_response::<GetTopicResponse>(&response)?;
        Ok(Some(TopicDetails::try_from(wire_resp)?))
    }

    async fn get_topics(&self, stream_id: &Identifier) -> Result<Vec<Topic>, IggyError> {
        super::read_whole_list(self, |query| async move {
            self.get_topics_page(stream_id, &query).await
        })
        .await
    }

    async fn get_topics_page(
        &self,
        stream_id: &Identifier,
        query: &NamedPageQuery,
    ) -> Result<Page<Topic>, IggyError> {
        fail_if_not_authenticated(self).await?;
        let request = GetTopicsRequest {
            stream_id: identifier_to_wire(stream_id)?,
            page: WirePageQuery::try_from(query)?,
        };
        let response = self
            .send_raw_with_response(GET_TOPICS_CODE, request.to_bytes())
            .await?;
        let page = super::decode_response::<PageResponse<TopicResponse>>(&response)?;
        page_from_wire(page, Topic::try_from)
    }

    async fn create_topic(
        &self,
        stream_id: &Identifier,
        name: &str,
        options: &TopicCreateOptions,
    ) -> Result<TopicDetails, IggyError> {
        fail_if_not_authenticated(self).await?;
        let wire_stream_id = identifier_to_wire(stream_id)?;
        let wire_name = WireName::new(name).map_err(|_| IggyError::InvalidFormat)?;
        let response = self
            .send_raw_with_response(
                CREATE_TOPIC_CODE,
                CreateTopicRequest {
                    stream_id: wire_stream_id,
                    partitions_count: options.partitions_count.unwrap_or(DEFAULT_PARTITIONS_COUNT),
                    name: wire_name,
                    options: options.to_wire()?,
                }
                .to_bytes(),
            )
            .await?;
        let wire_resp = super::decode_response::<GetTopicResponse>(&response)?;
        Ok(TopicDetails::try_from(wire_resp)?)
    }

    async fn update_topic(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        options: &TopicUpdateOptions,
    ) -> Result<(), IggyError> {
        fail_if_not_authenticated(self).await?;
        let patch = options.to_patch()?;
        let target = ResourceTarget::Topic {
            stream_id: identifier_to_wire(stream_id)?,
            topic_id: identifier_to_wire(topic_id)?,
        };
        super::update_resource(self, target, patch).await
    }

    async fn delete_topic(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
    ) -> Result<(), IggyError> {
        fail_if_not_authenticated(self).await?;
        let wire_stream_id = identifier_to_wire(stream_id)?;
        let wire_topic_id = identifier_to_wire(topic_id)?;
        let _: Bytes = self
            .send_raw_with_response(
                DELETE_TOPIC_CODE,
                DeleteTopicRequest {
                    stream_id: wire_stream_id,
                    topic_id: wire_topic_id,
                }
                .to_bytes(),
            )
            .await?;
        Ok(())
    }
}
