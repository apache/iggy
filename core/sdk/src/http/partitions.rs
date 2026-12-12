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

use crate::http::http_client::HttpClient;
use crate::http::http_transport::HttpTransport;
use crate::http::path::encode_segment;
use crate::prelude::{Identifier, IggyError};
use async_trait::async_trait;
use iggy_common::create_partitions::CreatePartitions;
use iggy_common::delete_partitions::DeletePartitions;
use iggy_common::{Page, PageQuery, Partition, PartitionClient};

#[async_trait]
impl PartitionClient for HttpClient {
    async fn create_partitions(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        partitions_count: u32,
    ) -> Result<(), IggyError> {
        let _: reqwest::Response = self
            .post(
                &get_path(&stream_id.as_cow_str(), &topic_id.as_cow_str()),
                &CreatePartitions {
                    stream_id: stream_id.clone(),
                    topic_id: topic_id.clone(),
                    partitions_count,
                },
            )
            .await?;
        self.send_contexts.invalidate_topic_discovery();
        Ok(())
    }

    async fn delete_partitions(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        partitions_count: u32,
    ) -> Result<(), IggyError> {
        let _: reqwest::Response = self
            .delete_with_query(
                &get_path(&stream_id.as_cow_str(), &topic_id.as_cow_str()),
                &DeletePartitions {
                    stream_id: stream_id.clone(),
                    topic_id: topic_id.clone(),
                    partitions_count,
                },
            )
            .await?;
        self.send_contexts.invalidate_topic_discovery();
        Ok(())
    }

    async fn get_partitions_page(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        query: &PageQuery,
    ) -> Result<Page<Partition>, IggyError> {
        query.validate()?;
        let response = self
            .get_with_query(
                &get_path(&stream_id.as_cow_str(), &topic_id.as_cow_str()),
                &query.http_query_pairs(),
            )
            .await?;
        response
            .json()
            .await
            .map_err(|_| IggyError::InvalidJsonResponse)
    }
}

fn get_path(stream_id: &str, topic_id: &str) -> String {
    let encoded_stream = encode_segment(stream_id);
    let encoded_topic = encode_segment(topic_id);
    format!("streams/{encoded_stream}/topics/{encoded_topic}/partitions")
}
