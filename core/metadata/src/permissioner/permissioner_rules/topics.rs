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

use crate::permissioner::Permissioner;
use iggy_common::IggyError;

impl Permissioner {
    /// Inheritance: `manage_streams` -> `read_streams` -> `read_topics`
    ///
    /// # Errors
    /// `IggyError::Unauthorized` when no grant lets `user_id` read the topic.
    pub fn get_topic(
        &self,
        user_id: u32,
        stream_id: usize,
        topic_id: usize,
    ) -> Result<(), IggyError> {
        self.read_grants(user_id, stream_id)
            .reads_topic(topic_id)
            .then_some(())
            .ok_or(IggyError::Unauthorized)
    }

    /// Inheritance: `manage_streams` -> `manage_topics`
    ///
    /// # Errors
    /// `IggyError::Unauthorized` when no grant lets `user_id` manage the topics of the stream.
    pub fn create_topic(&self, user_id: u32, stream_id: usize) -> Result<(), IggyError> {
        if let Some(global) = self.users_permissions.get(&user_id)
            && (global.manage_streams || global.manage_topics)
        {
            return Ok(());
        }

        if let Some(stream_permissions) = self.users_streams_permissions.get(&(user_id, stream_id))
            && (stream_permissions.manage_stream || stream_permissions.manage_topics)
        {
            return Ok(());
        }

        Err(IggyError::Unauthorized)
    }

    /// Checks that `user_id` may update the topic: the global `manage_streams` or
    /// `manage_topics` grant, the stream `manage_stream` or `manage_topics`
    /// grant, or the topic `manage_topic` grant.
    ///
    /// # Errors
    /// `IggyError::Unauthorized` when no grant lets `user_id` manage the topic.
    pub fn update_topic(
        &self,
        user_id: u32,
        stream_id: usize,
        topic_id: usize,
    ) -> Result<(), IggyError> {
        self.manage_topic(user_id, stream_id, topic_id)
    }

    /// Checks that `user_id` may delete the topic, under the same gate as
    /// [`Self::update_topic`].
    ///
    /// # Errors
    /// `IggyError::Unauthorized` when no grant lets `user_id` manage the topic.
    pub fn delete_topic(
        &self,
        user_id: u32,
        stream_id: usize,
        topic_id: usize,
    ) -> Result<(), IggyError> {
        self.manage_topic(user_id, stream_id, topic_id)
    }

    /// Inheritance: `manage_streams` -> `manage_topics`
    fn manage_topic(
        &self,
        user_id: u32,
        stream_id: usize,
        topic_id: usize,
    ) -> Result<(), IggyError> {
        if let Some(global) = self.users_permissions.get(&user_id)
            && (global.manage_streams || global.manage_topics)
        {
            return Ok(());
        }

        if let Some(stream_permissions) = self.users_streams_permissions.get(&(user_id, stream_id))
        {
            if stream_permissions.manage_stream || stream_permissions.manage_topics {
                return Ok(());
            }

            if let Some(topics) = &stream_permissions.topics
                && let Some(topic_permissions) = topics.get(&topic_id)
                && topic_permissions.manage_topic
            {
                return Ok(());
            }
        }

        Err(IggyError::Unauthorized)
    }
}
